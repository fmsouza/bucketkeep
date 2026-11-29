pub struct Credentials {
    pub access_key_id: String,
    pub secret_access_key: Secret,
    pub session_token: Option<Secret>,
    pub continuation_token: Option<String>,
}

pub struct SigningParams<'a> {
    pub secret_access_key: &'a Secret,
    pub session_token: Option<&'a Secret>,
}
