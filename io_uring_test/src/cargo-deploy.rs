use clap::{Arg, Command};
use std::process::{Command as ProcessCommand, exit};
use std::path::Path;

fn main() {
    let mut args: Vec<String> = std::env::args().collect();

    // Remove the first argument if it's "deploy" (when called as cargo deploy)
    if args.len() > 1 && args[1] == "deploy" {
        args.remove(1);
    }

    let app = Command::new("cargo-deploy")
        .about("Deploy networking_test binary to remote hosts via Docker and SCP")
        .version("0.1.0")
        .arg(
            Arg::new("ips")
                .help("IP addresses of target hosts")
                .required(true)
                .num_args(1..)
                .value_name("IP")
        );

    // Parse the modified args
    let matches = app.try_get_matches_from(args).unwrap_or_else(|e| {
        e.exit();
    });

    // Extract IP addresses
    let ips: Vec<&str> = matches.get_many::<String>("ips")
        .unwrap_or_default()
        .map(|s| s.as_str())
        .collect();

    if ips.is_empty() {
        eprintln!("Error: At least one IP address is required");
        exit(1);
    }

    println!("Starting deployment to {} host(s): {}", ips.len(), ips.join(", "));

    // Step 1: Run docker build --output . .
    println!("\n🔨 Building Docker container and extracting binary...");
    let docker_status = ProcessCommand::new("docker")
        .args(&["build", "--output", ".", "."])
        .status()
        .expect("Failed to execute docker command. Make sure Docker is installed and running.");

    if !docker_status.success() {
        eprintln!("❌ Docker build failed");
        exit(1);
    }

    // Check if the binary was created
    if !Path::new("networking_test").exists() && !Path::new("networking_test.exe").exists() {
        eprintln!("❌ networking_test binary not found after Docker build");
        exit(1);
    }

    let binary_name = if Path::new("networking_test").exists() {
        "networking_test"
    } else {
        "networking_test.exe"
    };

    println!("✅ Docker build completed successfully");

    // Step 2: Deploy to each IP
    for ip in &ips {
        println!("\n📡 Deploying to {}...", ip);

        // SCP the binary
        println!("  📦 Copying {} to {}...", binary_name, ip);
        let scp_status = ProcessCommand::new("scp")
            .args(&[binary_name, &format!("{}:~/", ip)])
            .status();

        match scp_status {
            Ok(status) if status.success() => {
                println!("  ✅ File copied successfully to {}", ip);
            }
            Ok(_) => {
                eprintln!("  ❌ SCP failed for {}", ip);
                continue;
            }
            Err(e) => {
                eprintln!("  ❌ Failed to execute SCP for {}: {}", ip, e);
                eprintln!("     Make sure SSH is configured and SCP is available");
                continue;
            }
        }

        // SSH to change permissions
        println!("  🔐 Setting permissions on {}...", ip);
        let ssh_status = ProcessCommand::new("ssh")
            .args(&[ip, "chmod", "777", "~/networking_test"])
            .status();

        match ssh_status {
            Ok(status) if status.success() => {
                println!("  ✅ Permissions set successfully on {}", ip);
            }
            Ok(_) => {
                eprintln!("  ❌ Failed to set permissions on {}", ip);
            }
            Err(e) => {
                eprintln!("  ❌ Failed to execute SSH command for {}: {}", ip, e);
                eprintln!("     Make sure SSH is configured and available");
            }
        }
    }

    println!("\n🎉 Deployment process completed!");
}
