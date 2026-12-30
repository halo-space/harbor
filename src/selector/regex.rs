use crate::{net, selector};

pub fn select(response: &net::Response, expr: &str) -> Result<Vec<String>, selector::Error> {
    let text = response
        .text()
        .map_err(|error| selector::Error::Message(error.to_string()))?;
    Ok(captures(&text, &compile(expr)?))
}

pub(crate) fn compile(expr: &str) -> Result<regex::Regex, selector::Error> {
    regex::Regex::new(expr).map_err(|error| selector::Error::Message(error.to_string()))
}

pub(crate) fn captures(text: &str, regex: &regex::Regex) -> Vec<String> {
    regex
        .captures_iter(text)
        .filter_map(|captures| {
            captures
                .get(1)
                .or_else(|| captures.get(0))
                .map(|value| value.as_str().to_string())
        })
        .collect()
}
