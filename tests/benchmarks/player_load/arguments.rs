use clap::{Arg, value_parser};

pub fn rate(name: &'static str, default: &'static str, help: &'static str) -> Arg {
    Arg::new(name)
        .long(name)
        .value_parser(value_parser!(u32).range(1..=1_000_000_000))
        .default_value(default)
        .help(help)
}
