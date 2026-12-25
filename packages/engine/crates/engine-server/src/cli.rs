use std::{ffi::OsString, path::PathBuf};

pub(crate) const USAGE: &str = "Usage: anywhere-engine [--config <file>] [--host <host>] \
    [--port <0..65535>] [--parent-control]\n\
    anywhere-engine db status|upgrade [--config FILE | --sqlite FILE] (stop all nodes and back up before upgrade)\n\
    --config accepts deployment JSON or YAML. With no file, use ANYWHERE_* defaults.\n\
    --port 0 requests an ephemeral port. Relative SQLite paths use the working directory.\n";

#[derive(Default)]
pub(crate) struct Cli {
    pub(crate) config: Option<PathBuf>,
    pub(crate) host: Option<String>,
    pub(crate) port: Option<u16>,
    pub(crate) parent_control: bool,
}

impl Cli {
    pub(crate) fn parse(
        args: impl IntoIterator<Item = OsString>,
    ) -> Result<Option<Self>, &'static str> {
        let mut args = args.into_iter();
        let mut cli = Self::default();
        while let Some(arg) = args.next() {
            let arg = arg.to_str().ok_or("invalid command-line option")?;
            let (flag, inline) = match arg.split_once('=') {
                Some((flag, value)) => (flag, Some(OsString::from(value))),
                None => (arg, None),
            };
            match flag {
                "-h" | "--help" if inline.is_none() => return Ok(None),
                "--parent-control" if inline.is_none() => cli.parent_control = true,
                "--config" | "--host" | "--port" => {
                    let value = inline
                        .or_else(|| {
                            args.next()
                                .filter(|arg| !arg.as_encoded_bytes().starts_with(b"--"))
                        })
                        .ok_or(match flag {
                            "--config" => "--config requires a file path or an empty argument",
                            "--host" => "--host requires an address",
                            _ => "--port requires an integer in 0..65535",
                        })?;
                    match flag {
                        "--config" => cli.config = Some(PathBuf::from(value)),
                        "--host" => {
                            cli.host = Some(value.into_string().map_err(|_| "invalid --host")?)
                        }
                        _ => {
                            cli.port = Some(
                                value
                                    .to_str()
                                    .and_then(|value| value.parse().ok())
                                    .ok_or("--port requires an integer in 0..65535")?,
                            );
                        }
                    }
                }
                _ => return Err("unrecognized command-line option (see --help)"),
            }
        }
        Ok(Some(cli))
    }
}
