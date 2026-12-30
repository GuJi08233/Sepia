//! Bound upstream bodies independently of logging and protocol decoding.
pub(crate) use crate::stream_capture::RESPONSE_LIMIT;
pub(crate) const ERROR_BODY_LIMIT: usize = 16 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum BodyReadError {
    TooLarge,
    Interrupted,
    InvalidJson,
}

pub(crate) async fn read_limited(
    mut response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, BodyReadError> {
    if response.content_length().is_some_and(|n| n > limit as u64) {
        return Err(BodyReadError::TooLarge);
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| BodyReadError::Interrupted)?
    {
        if chunk.len() > limit - bytes.len() {
            return Err(BodyReadError::TooLarge);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

pub(crate) async fn read_json_limited(
    response: reqwest::Response,
    limit: usize,
) -> Result<serde_json::Value, BodyReadError> {
    let bytes = read_limited(response, limit).await?;
    serde_json::from_slice(&bytes).map_err(|_| BodyReadError::InvalidJson)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use futures_util::{StreamExt, stream};

    fn response(body: impl Into<reqwest::Body>) -> reqwest::Response {
        axum::http::Response::new(body.into()).into()
    }

    #[tokio::test]
    async fn bounded_reader_stops_at_first_excess() {
        for n in [3, 4, 5] {
            let body = vec![b'x'; n];
            let expected = if n > 4 {
                Err(BodyReadError::TooLarge)
            } else {
                Ok(body.clone())
            };
            assert_eq!(read_limited(response(body), 4).await, expected);
        }
        for sizes in [vec![5], vec![2, 2, 1]] {
            let chunks = stream::iter(
                sizes
                    .into_iter()
                    .map(|n| Ok::<_, std::io::Error>(Bytes::from(vec![b'x'; n]))),
            )
            .chain(stream::poll_fn(|_| panic!("polled past the limit")));
            let result = read_limited(response(reqwest::Body::wrap_stream(chunks)), 4).await;
            assert_eq!(result, Err(BodyReadError::TooLarge));
        }
    }

    #[tokio::test]
    async fn bounded_json_waits_for_complete_utf8_and_rejects_interruptions() {
        let json = "\"界\"";
        let chunks = stream::iter(json.bytes().map(|b| Ok::<_, std::io::Error>(vec![b])));
        let body = response(reqwest::Body::wrap_stream(chunks));
        assert_eq!(read_json_limited(body, json.len()).await.unwrap(), "界");
        let chunks = stream::iter([Ok("1"), Err(std::io::Error::other("closed"))]);
        let body = response(reqwest::Body::wrap_stream(chunks));
        assert_eq!(
            read_json_limited(body, 4).await,
            Err(BodyReadError::Interrupted)
        );
        assert_eq!(
            read_json_limited(response("{"), 4).await,
            Err(BodyReadError::InvalidJson)
        );
    }
}
