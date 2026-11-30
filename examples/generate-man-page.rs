use clap_mangen::Man;
use conf::{Conf, ParsedEnv};
use serengeti::config::Config;
use std::{env, fs, path::PathBuf};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = env::args_os()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("man/serengeti.1"));
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    let parsed_env = ParsedEnv::default();
    let program_options = Config::PROGRAM_OPTIONS.iter().collect::<Vec<_>>();
    let parser = Config::get_parser(&parsed_env, program_options)?;

    let man = Man::new(parser.into_command());
    let mut buf = Vec::new();
    man.render(&mut buf)?;
    fs::write(&path, buf)?;
    println!("wrote {}", path.display());

    Ok(())
}
