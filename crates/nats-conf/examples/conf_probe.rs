// SPDX-License-Identifier: Apache-2.0
//! Test-only helper for tools/compare.py. Use public test fixtures only.
//! Its stdout contains the expanded config, captured in memory by the harness.
use nats_conf::{digest_input, parse_file_with_env, Children, Map, Token, Tokens, Value};
use std::fmt::Write;
use std::io::{self, BufRead};

fn object(m: &Map, tokens: &Tokens, types: &mut String, pos: &mut String) {
    types.push('{');
    for (k, v) in m {
        let t = &tokens[k];
        write!(pos, "{}:{}:{};", t.line, t.position, t.used_variable).unwrap();
        schema(v, t, types, pos);
    }
    types.push('}');
}

fn schema(v: &Value, t: &Token, types: &mut String, pos: &mut String) {
    match (v, &t.children) {
        (Value::Map(m), Children::Map(children)) => object(m, children, types, pos),
        (Value::Array(a), Children::Array(children)) => {
            types.push('[');
            for (v, t) in a.iter().zip(children) {
                schema(v, t, types, pos);
            }
            types.push(']');
        }
        (Value::DateTime(_), _) => types.push('d'),
        (Value::String(_) | Value::Bytes(_), _) => types.push('s'),
        (Value::Integer(_), _) => types.push('i'),
        (Value::Bool(_), _) => types.push('b'),
        (Value::Float(_), _) => types.push('f'),
        _ => panic!("invalid token tree"),
    }
}

fn main() {
    for path in io::stdin().lock().lines() {
        let Ok(c) = parse_file_with_env(path.unwrap(), |k| std::env::var(k).ok()) else {
            println!("error");
            continue;
        };
        let mut types = String::new();
        let mut pos = String::new();
        object(&c.values, &c.tokens, &mut types, &mut pos);
        let canonical = String::from_utf8(digest_input(&c.values).unwrap()).unwrap();
        print!("{types}\t{pos}\t{canonical}");
    }
}
