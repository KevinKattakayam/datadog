//! Shared Kafka client authentication for the consumer, alerts and DLQ.
//! Passwords are read from files and are never formatted into diagnostics.
use std::{env, fs};

use rdkafka::config::ClientConfig;

#[derive(Clone)]
pub struct KafkaSecurity {
    protocol: String,
    user: Option<String>,
    password: Option<String>,
    ca_file: Option<String>,
}

impl KafkaSecurity {
    pub fn from_env() -> Result<Self, String> {
        let protocol = env::var("KAFKA_SECURITY_PROTOCOL").unwrap_or_else(|_| "PLAINTEXT".into());
        let mechanism = env::var("KAFKA_SASL_MECHANISM").unwrap_or_default();
        let user = env::var("KAFKA_SASL_USERNAME").unwrap_or_default();
        let path = env::var("KAFKA_SASL_PASSWORD_FILE").unwrap_or_default();
        let ca = env::var("KAFKA_TLS_CA_FILE").unwrap_or_default();
        Self::validate(&protocol, &mechanism, &user, &path, &ca)?;
        let password = if path.is_empty() {
            None
        } else {
            let raw = fs::read_to_string(&path).map_err(|_| "cannot read Kafka password file")?;
            let value = raw.strip_suffix('\n').unwrap_or(&raw);
            if value.is_empty() || value.chars().any(|c| matches!(c, '\n' | '\r' | '\0')) {
                return Err("invalid Kafka password file".into());
            }
            Some(value.to_owned())
        };
        Ok(Self {
            protocol,
            user: (!user.is_empty()).then_some(user),
            password,
            ca_file: (!ca.is_empty()).then_some(ca),
        })
    }

    fn validate(
        protocol: &str,
        mechanism: &str,
        user: &str,
        path: &str,
        ca: &str,
    ) -> Result<(), String> {
        match protocol {
            "PLAINTEXT"
                if mechanism.is_empty() && user.is_empty() && path.is_empty() && ca.is_empty() =>
            {
                Ok(())
            }
            "SASL_PLAINTEXT"
                if mechanism == "PLAIN"
                    && !user.is_empty()
                    && !path.is_empty()
                    && ca.is_empty() =>
            {
                Ok(())
            }
            "SASL_SSL"
                if mechanism == "PLAIN"
                    && !user.is_empty()
                    && !path.is_empty()
                    && !ca.is_empty() =>
            {
                Ok(())
            }
            _ => Err("invalid Kafka security configuration".into()),
        }
    }

    pub fn authenticated(&self) -> bool {
        self.user.is_some() && self.password.is_some()
    }

    pub fn apply(&self, config: &mut ClientConfig) {
        config.set("security.protocol", &self.protocol);
        if let (Some(user), Some(password)) = (&self.user, &self.password) {
            config.set("sasl.mechanism", "PLAIN");
            config.set("sasl.username", user);
            config.set("sasl.password", password);
        }
        if let Some(path) = &self.ca_file {
            config.set("ssl.ca.location", path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::KafkaSecurity;

    #[test]
    fn security_modes_fail_closed() {
        assert!(KafkaSecurity::validate("PLAINTEXT", "", "", "", "").is_ok());
        assert!(KafkaSecurity::validate("PLAINTEXT", "PLAIN", "user", "file", "").is_err());
        assert!(KafkaSecurity::validate("SASL_PLAINTEXT", "PLAIN", "user", "file", "").is_ok());
        assert!(KafkaSecurity::validate("SASL_SSL", "PLAIN", "user", "file", "ca").is_ok());
        assert!(KafkaSecurity::validate("SASL_SSL", "PLAIN", "user", "file", "").is_err());
    }
}
