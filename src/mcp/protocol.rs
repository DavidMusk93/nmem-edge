use axum::http::HeaderMap;
use serde_json::{json, Value};

pub const JSON_RPC_VERSION: &str = "2.0";
pub const PARSE_ERROR: i64 = -32700;
pub const INVALID_REQUEST: i64 = -32600;
pub const METHOD_NOT_FOUND: i64 = -32601;
pub const INVALID_PARAMS: i64 = -32602;
pub const INTERNAL_ERROR: i64 = -32603;
pub const REQUEST_TIMEOUT: i64 = -32001;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResponseEncoding {
    Json,
    Sse,
}

#[derive(Clone, Debug)]
pub struct RpcRequest {
    pub id: Option<Value>,
    pub method: String,
    pub params: Value,
}

pub fn parse_request(body: &[u8]) -> Result<RpcRequest, Value> {
    let value: Value = serde_json::from_slice(body)
        .map_err(|_| error_response(Value::Null, PARSE_ERROR, "Parse error"))?;
    let object = value
        .as_object()
        .ok_or_else(|| error_response(Value::Null, INVALID_REQUEST, "Invalid Request"))?;
    if object.get("jsonrpc").and_then(Value::as_str) != Some(JSON_RPC_VERSION) {
        return Err(error_response(
            object.get("id").cloned().unwrap_or(Value::Null),
            INVALID_REQUEST,
            "Invalid Request",
        ));
    }
    let method = object
        .get("method")
        .and_then(Value::as_str)
        .filter(|method| !method.is_empty())
        .ok_or_else(|| {
            error_response(
                object.get("id").cloned().unwrap_or(Value::Null),
                INVALID_REQUEST,
                "Invalid Request",
            )
        })?
        .to_owned();
    let id = object.get("id").cloned();
    if id
        .as_ref()
        .is_some_and(|id| !id.is_string() && !id.is_number())
    {
        return Err(error_response(
            Value::Null,
            INVALID_REQUEST,
            "Invalid Request",
        ));
    }
    let params = object.get("params").cloned().unwrap_or_else(|| json!({}));
    if !params.is_object() {
        return Err(error_response(
            id.unwrap_or(Value::Null),
            INVALID_PARAMS,
            "Invalid params",
        ));
    }
    Ok(RpcRequest { id, method, params })
}

pub fn success_response(id: Value, result: Value) -> Value {
    json!({"jsonrpc": JSON_RPC_VERSION, "id": id, "result": result})
}

pub fn error_response(id: Value, code: i64, message: impl Into<String>) -> Value {
    json!({
        "jsonrpc": JSON_RPC_VERSION,
        "id": id,
        "error": {"code": code, "message": message.into()}
    })
}

pub fn response_encoding(headers: &HeaderMap) -> Option<ResponseEncoding> {
    let accept = headers
        .get(axum::http::header::ACCEPT)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("*/*");
    let mut json = false;
    let mut sse = false;
    let mut wildcard = false;
    for item in accept.split(',') {
        match item.split(';').next().unwrap_or_default().trim() {
            "application/json" => json = true,
            "text/event-stream" => sse = true,
            "*/*" => wildcard = true,
            _ => {}
        }
    }
    if json || wildcard {
        Some(ResponseEncoding::Json)
    } else if sse {
        Some(ResponseEncoding::Sse)
    } else {
        None
    }
}

pub fn is_json_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json"))
}
