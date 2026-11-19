//! The kinds of upstream call the pool limits apart
//!
//! A hung `getBlock` on one upstream must not hold back node reads and sends
//! there, so each route has its own permits and deadline on every upstream.

use serde_json::Value;

use crate::cache::SUBMIT_METHODS;

/// A kind of upstream call
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Route {
    /// `getSlot`
    Tip,
    /// `getBlock` and `getBlocks`
    Blocks,
    /// `getProgramAccounts`, which can take seconds on a healthy upstream
    Scans,
    /// Transaction submits, and any batch holding one
    Sends,
    /// Everything else
    Reads,
}

impl Route {
    /// How many routes there are
    pub const COUNT: usize = 5;

    /// Every route, at its index
    pub const ALL: [Route; Route::COUNT] = [Route::Tip, Route::Blocks, Route::Scans, Route::Sends, Route::Reads];

    /// Sort a JSON-RPC request or batch into its route
    pub fn of(body: &Value) -> Self {
        match body {
            Value::Array(calls) => {
                let is_send = |call: &Value| Self::of_method(method_of(call)) == Route::Sends;
                if calls.iter().any(is_send) {
                    Route::Sends
                } else {
                    Route::Reads
                }
            }
            Value::Object(_) => Self::of_method(method_of(body)),
            Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => Route::Reads,
        }
    }

    fn of_method(method: &str) -> Self {
        if method == "getSlot" {
            return Route::Tip;
        }
        if method == "getBlock" || method == "getBlocks" {
            return Route::Blocks;
        }
        if method == "getProgramAccounts" {
            return Route::Scans;
        }
        if SUBMIT_METHODS.contains(&method) {
            return Route::Sends;
        }
        Route::Reads
    }

    /// Give the position in arrays that hold one entry per route
    pub fn index(self) -> usize {
        self as usize
    }

    /// Give the name in logs and stats
    pub fn name(self) -> &'static str {
        match self {
            Route::Tip => "tip",
            Route::Blocks => "blocks",
            Route::Scans => "scans",
            Route::Sends => "sends",
            Route::Reads => "reads",
        }
    }
}

/// The method of one JSON-RPC call, or nothing
fn method_of(call: &Value) -> &str {
    call.get("method")
        .and_then(Value::as_str)
        .unwrap_or("")
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn call(method: &str) -> Value {
        json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": []})
    }

    // each method lands on its route
    #[test]
    fn methods() {
        assert_eq!(Route::of(&call("getSlot")), Route::Tip);
        assert_eq!(Route::of(&call("getBlock")), Route::Blocks);
        assert_eq!(Route::of(&call("getBlocks")), Route::Blocks);
        assert_eq!(Route::of(&call("getProgramAccounts")), Route::Scans);
        assert_eq!(Route::of(&call("sendTransaction")), Route::Sends);
        assert_eq!(Route::of(&call("getAccountInfo")), Route::Reads);
        assert_eq!(Route::of(&json!("getSlot")), Route::Reads);
    }

    // a batch holding a send is a send, any other batch a read
    #[test]
    fn batches() {
        let sends = json!([call("getAccountInfo"), call("sendTransaction")]);
        let reads = json!([call("getBlock"), call("getSlot")]);

        assert_eq!(Route::of(&sends), Route::Sends);
        assert_eq!(Route::of(&reads), Route::Reads);
    }

    // every route sits at its own index
    #[test]
    fn indexes() {
        for (index, route) in Route::ALL.iter().enumerate() {
            assert_eq!(route.index(), index);
        }
    }
}
