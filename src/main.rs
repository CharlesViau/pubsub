mod cli;

#[cfg(test)]
#[path = "../tests/cli/mod.rs"]
mod tests;

fn main() -> std::process::ExitCode {
    cli::run()
}
