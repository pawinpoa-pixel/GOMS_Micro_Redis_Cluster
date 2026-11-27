use clap::Parser;

/// A Micro-Redis storage node.
#[derive(Parser, Debug)]
#[command(version, about)]
pub struct Args {
    /// Port to listen on
    #[arg(short, long, default_value_t = 6379)]
    pub port: u16,
}
