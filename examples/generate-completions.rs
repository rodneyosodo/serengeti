use conf::completion::{Shell, write_completion};
use serengeti::config::Config;
use std::{env, fs, path::PathBuf};

fn filename(shell: Shell) -> &'static str {
    match shell {
        Shell::Bash => "serengeti.bash",
        Shell::Elvish => "serengeti.elv",
        Shell::Fish => "serengeti.fish",
        Shell::PowerShell => "serengeti.ps1",
        Shell::Zsh => "_serengeti",
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let out_dir = env::args_os()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("completions"));
    fs::create_dir_all(&out_dir)?;

    for shell in [
        Shell::Bash,
        Shell::Elvish,
        Shell::Fish,
        Shell::PowerShell,
        Shell::Zsh,
    ] {
        let path = out_dir.join(filename(shell));
        let mut file = fs::File::create(&path)?;
        write_completion::<Config, _>(shell, Some("serengeti"), &mut file)?;
        println!("wrote {}", path.display());
    }

    Ok(())
}
