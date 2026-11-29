// I-4: hand-written Debug that redacts secret fields.
#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct AuthConfig {
    pub jwt_token: Option<String>,
    pub backend_secret: Option<String>,
    pub admin_secret: Option<String>,
    #[serde(default, with = "auth_backend_session_serde")]
    pub backend_session: Option<serde_json::Value>,
    /// The app id a browser's device account was founded under, when its
    /// proof (`jwt_token`) is signed for the endpoint instead. Not a
    /// credential: the app's backend checks it is its own app id and states
    /// it to the core as the prelude's `local_first_founding`; a core reads
    /// only that. Left out of the JSON when unset, so every other prelude
    /// is byte for byte what it was (`AuthConfig` is only ever JSON).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_first_founding: Option<String>,
    /// The endpoint URL a device account's proof (`jwt_token`) is signed
    /// for, as the app's backend vouches for it when it relays that device
    /// (with `backend_secret`): stated to the core as the prelude's
    /// `local_first_audience`, beside `local_first_founding`. Not a
    /// credential, and never stated by a client itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_first_audience: Option<String>,
}

mod auth_backend_session_serde {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S>(value: &Option<serde_json::Value>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        if serializer.is_human_readable() {
            return value.serialize(serializer);
        }

        let json = value
            .as_ref()
            .map(|session| serde_json::to_string(session).map_err(serde::ser::Error::custom))
            .transpose()?;

        json.serialize(serializer)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<serde_json::Value>, D::Error>
    where
        D: Deserializer<'de>,
    {
        if deserializer.is_human_readable() {
            return Option::<serde_json::Value>::deserialize(deserializer);
        }

        let json = Option::<String>::deserialize(deserializer)?;
        json.map(|session| serde_json::from_str(&session).map_err(serde::de::Error::custom))
            .transpose()
    }
}

impl std::fmt::Debug for AuthConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthConfig")
            .field("jwt_token", &self.jwt_token.as_ref().map(|_| "<redacted>"))
            .field(
                "backend_secret",
                &self.backend_secret.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "admin_secret",
                &self.admin_secret.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "backend_session",
                &self.backend_session.as_ref().map(|_| "<redacted>"),
            )
            .field("local_first_founding", &self.local_first_founding)
            .field("local_first_audience", &self.local_first_audience)
            .finish()
    }
}
