use std::{io, net::IpAddr, time::Duration};

use sqlx_core::{Url, connection::ConnectOptions, percent_encoding::percent_decode_str};
use sqlx_postgres::PgConnectOptions;

use crate::store::StoreError;

#[cfg(test)]
pub(super) fn parse(dsn: &str) -> Result<(PgConnectOptions, Option<Duration>), StoreError> {
    let (mut options, budget) = parse_endpoints(dsn)?;
    if options.len() != 1 {
        return Err(invalid_dsn());
    }
    Ok((options.remove(0), budget))
}

pub(super) fn parse_endpoints(
    dsn: &str,
) -> Result<(Vec<PgConnectOptions>, Option<Duration>), StoreError> {
    let dsn = dsn.trim_start();
    if dsn.is_empty() || dsn.contains('\0') {
        return Err(invalid_dsn());
    }
    let is_postgres_url = dsn.split_once("://").is_some_and(|(scheme, _)| {
        scheme.eq_ignore_ascii_case("postgres") || scheme.eq_ignore_ascii_case("postgresql")
    });
    let urls = if is_postgres_url {
        endpoint_urls(dsn)?
    } else {
        let mut url: Url = "postgresql:///".parse().expect("constant PostgreSQL URL");
        url.query_pairs_mut().extend_pairs(keywords(dsn)?);
        vec![url]
    };
    let mut options = Vec::new();
    let mut budget = None;
    for url in urls {
        for endpoint in query_endpoints(url)? {
            let (option, timeout) = parse_url(endpoint)?;
            options.push(option);
            budget = timeout;
        }
    }
    Ok((options, budget))
}

fn endpoint_urls(dsn: &str) -> Result<Vec<Url>, StoreError> {
    let (scheme, rest) = dsn.split_once("://").ok_or_else(invalid_dsn)?;
    let (authority, suffix) = rest.split_at(rest.find(['/', '?', '#']).unwrap_or(rest.len()));
    let (userinfo, hosts) = authority.rsplit_once('@').map_or(("", authority), |(user, hosts)| {
        (&authority[..user.len() + 1], hosts)
    });
    if !hosts.contains(',') {
        return Ok(vec![dsn.parse().map_err(|_| invalid_dsn())?]);
    }
    hosts.split(',').map(|host| {
        if host.is_empty() {
            return Err(invalid_dsn());
        }
        format!("{scheme}://{userinfo}{host}{suffix}").parse().map_err(|_| invalid_dsn())
    }).collect()
}

fn query_endpoints(url: Url) -> Result<Vec<Url>, StoreError> {
    let pairs: Vec<_> = url.query_pairs().into_owned().collect();
    let last = |key| pairs.iter().rev().find(|(name, _)| name == key).map(|(_, value)| value.as_str());
    let host = last("host").unwrap_or_default();
    let port = last("port").unwrap_or_default();
    if !host.contains(',') && !port.contains(',') {
        return Ok(vec![url]);
    }
    let hosts: Vec<_> = host.split(',').collect();
    let ports: Vec<_> = port.split(',').collect();
    if hosts.iter().any(|host| host.is_empty()) || (ports.len() != 1 && ports.len() != hosts.len()) {
        return Err(invalid_dsn());
    }
    if url.host_str().is_some() {
        return Err(invalid_dsn());
    }
    Ok(hosts.iter().enumerate().map(|(index, host)| {
        let mut endpoint = url.clone();
        let port = ports[if ports.len() == 1 { 0 } else { index }];
        let mut query = endpoint.query_pairs_mut();
        query.clear()
            .extend_pairs(pairs.iter().filter(|(key, _)| !matches!(key.as_str(), "host" | "port")))
            .append_pair("host", host);
        if !port.is_empty() {
            query.append_pair("port", port);
        }
        drop(query);
        endpoint
    }).collect())
}

fn parse_url(mut url: Url) -> Result<(PgConnectOptions, Option<Duration>), StoreError> {
    if url.fragment().is_some()
        || [
            url.username(),
            url.password().unwrap_or_default(),
            url.path(),
            url.host_str().unwrap_or_default(),
        ]
        .into_iter()
        .any(|part| percent_decode_str(part).any(|byte| byte == 0))
    {
        return Err(invalid_dsn());
    }
    let mut parameters = Vec::new();
    let mut timeout = None;
    let mut host = url.host_str().map(str::to_owned);
    let mut address = None;
    for (key, value) in url.query_pairs() {
        if value.contains('\0') {
            return Err(invalid_dsn());
        }
        match key.as_ref() {
            "connect_timeout" => {
                let seconds: u64 = value.parse().map_err(|_| invalid_dsn())?;
                timeout = (seconds > 0).then(|| Duration::from_secs(seconds));
                continue;
            }
            "host" if !value.is_empty() && !value.contains(',') => host = Some(value.to_string()),
            "hostaddr" => {
                address = Some(value.parse::<IpAddr>().map_err(|_| invalid_dsn())?);
            }
            "port"
            | "dbname"
            | "user"
            | "password"
            | "application_name"
            | "options"
            | "sslmode"
            | "ssl-mode"
            | "sslrootcert"
            | "ssl-root-cert"
            | "ssl-ca"
            | "sslcert"
            | "ssl-cert"
            | "sslkey"
            | "ssl-key"
            | "statement-cache-capacity" => {}
            "options[search_path]" => continue,
            _ => return Err(invalid_dsn()),
        }
        parameters.push((key.into_owned(), value.into_owned()));
    }
    if host.as_ref().is_some_and(|host| host.contains(',')) {
        return Err(invalid_dsn());
    }
    if let (Some(address), Some(host)) = (address, host.as_deref()) {
        // SQLx uses the connection host for TLS name verification. It cannot
        // connect to hostaddr while authenticating a different DNS hostname.
        if host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<IpAddr>()
            .ok()
            != Some(address)
        {
            return Err(invalid_dsn());
        }
    }
    url.query_pairs_mut().clear().extend_pairs(parameters);
    let options = PgConnectOptions::from_url(&url).map_err(|_| invalid_dsn())?;
    Ok((options, timeout))
}

/// Libpq's conninfo form. Values may be quoted, and a backslash
/// quotes the next character in either form. Convert with URL form encoding.
fn keywords(dsn: &str) -> Result<Vec<(String, String)>, StoreError> {
    let mut chars = dsn.chars().peekable();
    let mut parameters = Vec::new();
    while chars.peek().is_some() {
        while chars
            .next_if(|character| character.is_ascii_whitespace())
            .is_some()
        {}
        if chars.peek().is_none() {
            break;
        }
        let mut key = String::new();
        while let Some(character) =
            chars.next_if(|character| character.is_ascii_alphanumeric() || *character == '_')
        {
            key.push(character);
        }
        while chars
            .next_if(|character| character.is_ascii_whitespace())
            .is_some()
        {}
        if key.is_empty() || chars.next() != Some('=') {
            return Err(invalid_dsn());
        }
        while chars
            .next_if(|character| character.is_ascii_whitespace())
            .is_some()
        {}
        let quoted = chars.next_if_eq(&'\'').is_some();
        let mut value = String::new();
        loop {
            match chars.next() {
                Some('\\') => value.push(chars.next().ok_or_else(invalid_dsn)?),
                Some('\'') if quoted => {
                    if chars
                        .peek()
                        .is_some_and(|character| !character.is_ascii_whitespace())
                    {
                        return Err(invalid_dsn());
                    }
                    break;
                }
                Some(character) if !quoted && character.is_ascii_whitespace() => break,
                Some(character) => value.push(character),
                None if quoted => return Err(invalid_dsn()),
                None => break,
            }
        }
        parameters.push((key, value));
    }
    Ok(parameters)
}

fn invalid_dsn() -> StoreError {
    StoreError::backend(io::Error::new(
        io::ErrorKind::InvalidInput,
        "invalid or unsupported PostgreSQL DSN",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::providers::postgres::database::{deployment_namespace, storage_namespace};

    #[test]
    fn message_bus_namespace_uses_endpoint_effective_database_and_schema() {
        let (base, _) =
            parse("postgresql://first@db.EXAMPLE:5432/fixture?sslmode=require").unwrap();
        let (reconfigured, _) = parse("host=db.example dbname=different port=5432 user=second password='fixture only' sslmode=disable").unwrap();
        let original = storage_namespace(&base, "main", "public");
        assert_eq!(original, storage_namespace(&reconfigured, "main", "public"));
        assert_ne!(
            original,
            storage_namespace(&reconfigured, "other", "public")
        );
        assert_ne!(original, storage_namespace(&reconfigured, "main", "other"));
        assert_ne!(
            original,
            storage_namespace(&base.clone().port(5433), "main", "public")
        );
        assert_ne!(
            original,
            storage_namespace(&base.clone().host("second.example"), "main", "public")
        );
        assert_ne!(
            storage_namespace(&base, "a:b", "c"),
            storage_namespace(&base, "a", "b:c")
        );
        let socket = base.clone().socket("/tmp/anywhere_pg");
        assert_ne!(original, storage_namespace(&socket, "main", "public"));
        assert_eq!(
            storage_namespace(&socket, "main", "public"),
            storage_namespace(&base.host("/tmp/anywhere_pg//"), "main", "public")
        );
    }

    #[test]
    fn supports_url_and_keyword_dsn_and_keeps_errors_free_of_values() {
        let pairs = keywords(
            r"host = '127.0.0.1' dbname='a b' user=a\ b password='a\'b\\c' sslmode=disable",
        )
        .unwrap();
        assert_eq!(
            pairs
                .iter()
                .map(|(key, value)| (key.as_str(), value.as_str()))
                .collect::<Vec<_>>(),
            [
                ("host", "127.0.0.1"),
                ("dbname", "a b"),
                ("user", "a b"),
                ("password", "a'b\\c"),
                ("sslmode", "disable")
            ]
        );
        let (url, timeout) =
            parse("postgresql://fixture@127.0.0.1:2345/db?sslmode=disable&connect_timeout=3")
                .unwrap();
        assert_eq!(url.get_host(), "127.0.0.1");
        assert_eq!(url.get_port(), 2345);
        assert_eq!(url.get_database(), Some("db"));
        assert_eq!(timeout, Some(Duration::from_secs(3)));
        let (keyword, _) =
            parse("host=/tmp/fixture port=2345 dbname='db name' user=fixture").unwrap();
        assert_eq!(
            keyword.get_socket().map(std::path::PathBuf::as_path),
            Some(std::path::Path::new("/tmp/fixture"))
        );
        assert_eq!(keyword.get_database(), Some("db name"));
        for unsupported in [
            "service=fixture-only",
            "host=a,b password=fixture-only",
            "host=a hostaddr=127.0.0.1 password=fixture-only",
            "postgresql://host/db?unrecognized=fixture-only",
            "password='fixture-only",
        ] {
            let error = parse(unsupported).unwrap_err();
            assert!(!format!("{error:?}").contains("fixture-only"));
        }
    }

    #[test]
    fn multi_host_url_and_keyword_forms_preserve_order_and_share_a_namespace() {
        let (url, timeout) = parse_endpoints(
            "postgresql://fixture@postgres-a:6432,postgres-b:7432/db?connect_timeout=3&sslmode=require",
        ).unwrap();
        let (keyword, _) = parse_endpoints(
            "host=postgres-b,postgres-a port=7432,6432 dbname=db user=fixture",
        ).unwrap();
        assert_eq!(timeout, Some(Duration::from_secs(3)));
        assert_eq!(
            url.iter().map(|endpoint| (endpoint.get_host(), endpoint.get_port())).collect::<Vec<_>>(),
            [("postgres-a", 6432), ("postgres-b", 7432)],
        );
        assert_eq!(
            deployment_namespace(&url[0], &url[1..], "db", "public"),
            deployment_namespace(&keyword[0], &keyword[1..], "db", "public"),
        );
        assert!(parse_endpoints("host=a,b port=1,2,3").is_err());
    }
}
