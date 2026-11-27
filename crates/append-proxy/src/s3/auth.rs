use super::{GatewayError, Request};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, Uri};
use chrono::Utc;
use object_store::aws::{AwsCredential, AwsCredentialProvider};
use percent_encoding::{percent_decode_str, utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};
use s3s_sigv4::{
    calculate_signature, create_canonical_request, create_canonical_request_with_raw_uri_path,
    create_string_to_sign, AmzDate, AuthorizationV4, CredentialV4, Payload, PresignedUrlV4,
};
use std::sync::Arc;
use subtle::ConstantTimeEq;

const ALGORITHM: &str = "AWS4-HMAC-SHA256";
const MAX_CLOCK_SKEW: i64 = 900;
const MAX_EXPIRATION: u32 = 7 * 24 * 60 * 60;
const DATE: &str = "x-amz-date";
const PAYLOAD: &str = "x-amz-content-sha256";
const TOKEN: &str = "x-amz-security-token";
const SIGNING_QUERY: &[&str] = &[
    "X-Amz-Algorithm",
    "X-Amz-Credential",
    "X-Amz-Date",
    "X-Amz-Expires",
    "X-Amz-SignedHeaders",
    "X-Amz-Signature",
    "X-Amz-Security-Token",
];
const AWS_URI_ENCODE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

pub(super) struct Signer {
    pub(super) access_key: String,
    pub(super) secret_key: String,
    pub(super) region: String,
    pub(super) upstream: AwsCredentialProvider,
}

struct Scope<'a> {
    algorithm: &'a str,
    credential: CredentialV4<'a>,
    names: Vec<&'a str>,
    date: AmzDate,
    signature: &'a str,
    payload: Payload<'a>,
    lifetime: i64,
}

impl Signer {
    pub(super) fn authenticate(&self, req: &mut Request) -> Result<(), GatewayError> {
        let query = query_pairs(req.uri().query())?;
        // Client gateway credentials are distinct from upstream session credentials.
        if req.headers().contains_key(TOKEN)
            || query.iter().any(|(key, _)| key == "X-Amz-Security-Token")
        {
            return Err(GatewayError::Signature);
        }
        let mut full_query = query;
        let presigned = full_query
            .iter()
            .any(|(key, _)| SIGNING_QUERY.contains(&key.as_str()));
        let scope = if presigned {
            if req.headers().contains_key(header::AUTHORIZATION) {
                return Err(GatewayError::Signature);
            }
            let auth = PresignedUrlV4::parse(&full_query, MAX_EXPIRATION)
                .map_err(|_| GatewayError::Signature)?;
            Scope {
                algorithm: auth.algorithm,
                credential: auth.credential,
                names: auth.signed_headers.to_vec(),
                date: auth.amz_date,
                signature: auth.signature,
                payload: payload(req.headers(), true)?,
                lifetime: auth.expires.as_secs(),
            }
        } else {
            let auth =
                AuthorizationV4::parse(unique(req.headers(), header::AUTHORIZATION.as_str())?)
                    .map_err(|_| GatewayError::Signature)?;
            Scope {
                algorithm: auth.algorithm,
                credential: auth.credential,
                names: auth.signed_headers,
                date: AmzDate::parse(unique(req.headers(), DATE)?)
                    .map_err(|_| GatewayError::Signature)?,
                signature: auth.signature,
                payload: payload(req.headers(), false)?,
                lifetime: MAX_CLOCK_SKEW,
            }
        };
        if scope.algorithm != ALGORITHM
            || scope.credential.aws_service != "s3"
            || scope.credential.access_key_id != self.access_key
            || scope.credential.date != scope.date.fmt_date().as_str()
        {
            return Err(GatewayError::Signature);
        }
        let signed_at = scope
            .date
            .to_time()
            .ok_or(GatewayError::Signature)?
            .as_second();
        let age = Utc::now().timestamp() - signed_at;
        if !(-MAX_CLOCK_SKEW..=scope.lifetime).contains(&age) {
            return Err(GatewayError::Expired);
        }
        if scope.names.windows(2).any(|pair| pair[0] >= pair[1])
            || !scope.names.contains(&"host")
            || scope.names.contains(&"authorization")
        {
            return Err(GatewayError::Signature);
        }
        for name in req.headers().keys() {
            let name = name.as_str();
            if name.starts_with("x-amz-")
                && !matches!(name, PAYLOAD | "x-amz-user-agent")
                && !scope.names.contains(&name)
            {
                return Err(GatewayError::Signature);
            }
        }
        let signed = canonical_headers(req.headers(), &scope.names)?;
        let mut canonical_query: Vec<_> = full_query
            .iter()
            .filter(|(name, _)| !presigned || name != "X-Amz-Signature")
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .collect();
        sort_query(&mut canonical_query);
        let context = (
            req.method().as_str(),
            req.uri().path(),
            canonical_query.as_slice(),
            signed.as_slice(),
        );
        let expected = hex::decode(scope.signature).map_err(|_| GatewayError::Signature)?;
        let verify = |canonical: String| {
            let string =
                create_string_to_sign(&canonical, &scope.date, scope.credential.aws_region, "s3");
            let computed = calculate_signature(
                &string,
                self.secret_key.as_bytes(),
                &scope.date,
                scope.credential.aws_region,
                "s3",
            );
            let computed = hex::decode(computed).expect("computed SHA-256 is hex");
            bool::from(computed.ct_eq(&expected))
        };
        if !verify(create_canonical_request_with_raw_uri_path(
            context.0,
            context.1,
            context.2,
            context.3,
            scope.payload,
        )) {
            let decoded = percent_decode_str(context.1)
                .decode_utf8()
                .map_err(|_| GatewayError::Invalid)?;
            if !verify(create_canonical_request(
                context.0,
                &decoded,
                context.2,
                context.3,
                scope.payload,
            )) {
                return Err(GatewayError::Signature);
            }
        }

        if presigned {
            // Strip only the signature envelope. Preserve the raw spelling and
            // order of operation parameters, including escapes in key names.
            let raw = req.uri().query().ok_or(GatewayError::Invalid)?;
            let remaining: Vec<_> = raw
                .split('&')
                .zip(full_query.drain(..))
                .filter(|(_, (name, _))| !SIGNING_QUERY.contains(&name.as_str()))
                .map(|(raw, _)| raw)
                .collect();
            let path = if remaining.is_empty() {
                req.uri().path().to_owned()
            } else {
                format!("{}?{}", req.uri().path(), remaining.join("&"))
            };
            *req.uri_mut() = path.parse().map_err(|_| GatewayError::Invalid)?;
            req.headers_mut()
                .entry(PAYLOAD)
                .or_insert(HeaderValue::from_static("UNSIGNED-PAYLOAD"));
        }
        req.headers_mut().remove(header::AUTHORIZATION);
        Ok(())
    }

    pub(super) async fn credentials(&self) -> Result<Arc<AwsCredential>, GatewayError> {
        self.upstream
            .get_credential()
            .await
            .map_err(|_| GatewayError::Backend)
    }

    pub(super) fn sign(
        &self,
        req: &mut Request,
        authority: &str,
        credential: &AwsCredential,
    ) -> Result<(), GatewayError> {
        let date_string = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
        let date = AmzDate::parse(&date_string).map_err(|_| GatewayError::Backend)?;
        let headers = req.headers_mut();
        headers.insert(
            header::HOST,
            HeaderValue::from_str(authority).map_err(|_| GatewayError::Backend)?,
        );
        headers.insert(
            DATE,
            HeaderValue::from_str(&date_string).map_err(|_| GatewayError::Backend)?,
        );
        headers.remove(TOKEN);
        if let Some(token) = &credential.token {
            let mut value = HeaderValue::from_str(token).map_err(|_| GatewayError::Backend)?;
            value.set_sensitive(true);
            headers.insert(TOKEN, value);
        }
        let headers = req.headers();
        let payload = payload(headers, false)?;
        let mut names: Vec<_> = headers
            .keys()
            .map(HeaderName::as_str)
            .filter(|name| {
                // Intermediaries may update these. S3 does not require them in
                // signed headers and all operation-specific headers remain signed.
                !matches!(
                    *name,
                    "user-agent" | "expect" | "x-amz-user-agent" | "content-length"
                )
            })
            .collect();
        names.sort_unstable();
        let pairs = query_pairs(req.uri().query())?;
        let mut query: Vec<_> = pairs
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
            .collect();
        sort_query(&mut query);
        let signed = canonical_headers(headers, &names)?;
        let canonical = create_canonical_request_with_raw_uri_path(
            req.method().as_str(),
            req.uri().path(),
            &query,
            &signed,
            payload,
        );
        let string = create_string_to_sign(&canonical, &date, &self.region, "s3");
        let signature = calculate_signature(
            &string,
            credential.secret_key.as_bytes(),
            &date,
            &self.region,
            "s3",
        );
        let auth = format!("{ALGORITHM} Credential={}/{}/{}/s3/aws4_request, SignedHeaders={}, Signature={signature}",
            credential.key_id, date.fmt_date(), self.region, names.join(";"));
        let mut auth = HeaderValue::from_str(&auth).map_err(|_| GatewayError::Backend)?;
        auth.set_sensitive(true);
        req.headers_mut().insert(header::AUTHORIZATION, auth);
        Ok(())
    }
}

pub(super) fn target_uri(origin: &Uri, uri: &Uri) -> Result<Uri, GatewayError> {
    let origin_path = uri
        .path_and_query()
        .filter(|path| path.path().starts_with('/'))
        .ok_or(GatewayError::Invalid)?;
    Uri::builder()
        .scheme(origin.scheme().unwrap().clone())
        .authority(origin.authority().unwrap().clone())
        .path_and_query(origin_path.clone())
        .build()
        .map_err(|_| GatewayError::Invalid)
}

fn unique<'a>(headers: &'a HeaderMap, name: &str) -> Result<&'a str, GatewayError> {
    let mut values = headers.get_all(name).iter();
    let value = values
        .next()
        .ok_or(GatewayError::Signature)?
        .to_str()
        .map_err(|_| GatewayError::Signature)?;
    if values.next().is_some() {
        return Err(GatewayError::Signature);
    }
    Ok(value)
}

fn canonical_headers<'a>(
    headers: &'a HeaderMap,
    names: &[&'a str],
) -> Result<Vec<(&'a str, &'a str)>, GatewayError> {
    let mut pairs = Vec::new();
    for name in names {
        let field =
            HeaderName::from_lowercase(name.as_bytes()).map_err(|_| GatewayError::Signature)?;
        let previous = pairs.len();
        for value in headers.get_all(field).iter() {
            pairs.push((*name, value.to_str().map_err(|_| GatewayError::Signature)?));
        }
        if pairs.len() == previous || (*name == "host" && pairs.len() != previous + 1) {
            return Err(GatewayError::Signature);
        }
    }
    Ok(pairs)
}

fn payload(headers: &HeaderMap, presigned: bool) -> Result<Payload<'_>, GatewayError> {
    let value = if presigned && !headers.contains_key(PAYLOAD) {
        "UNSIGNED-PAYLOAD"
    } else {
        unique(headers, PAYLOAD)?
    };
    match value {
        "UNSIGNED-PAYLOAD" => Ok(Payload::Unsigned),
        "STREAMING-UNSIGNED-PAYLOAD-TRAILER" => Ok(Payload::UnsignedMultipleChunksWithTrailer),
        value
            if value.len() == 64
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()) =>
        {
            Ok(Payload::SingleChunk(value))
        }
        value if value.starts_with("STREAMING-") => Err(GatewayError::WireSignature),
        _ => Err(GatewayError::Signature),
    }
}

fn query_pairs(query: Option<&str>) -> Result<Vec<(String, String)>, GatewayError> {
    let decode = |value| {
        percent_decode_str(value)
            .decode_utf8()
            .map(|text| text.into_owned())
            .map_err(|_| GatewayError::Invalid)
    };
    match query.filter(|query| !query.is_empty()) {
        Some(query) => query
            .split('&')
            .map(|part| {
                let (name, value) = part.split_once('=').unwrap_or((part, ""));
                Ok((decode(name)?, decode(value)?))
            })
            .collect(),
        None => Ok(Vec::new()),
    }
}

fn sort_query(query: &mut [(&str, &str)]) {
    // The canonical builder sorts names. Order duplicate encoded values first.
    query.sort_by_cached_key(|(name, value)| {
        (
            utf8_percent_encode(name, AWS_URI_ENCODE).to_string(),
            utf8_percent_encode(value, AWS_URI_ENCODE).to_string(),
        )
    });
}
