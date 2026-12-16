// Copyright 2013-2026 The NATS Authors
// SPDX-License-Identifier: Apache-2.0
// Modified: Rust regressions using NATS v2.15.4 conf test semantics.

use nats_conf::{
    digest_input, parse, parse_file, parse_file_with_checks, parse_with_checks, parse_with_env,
    Children, Map, Value,
};
use std::{
    fs,
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
};
use Value::{Array, Bool, Bytes, DateTime, Float, Integer, Map as Object, String as Text};

fn string(s: &str) -> Value {
    Text(s.to_owned())
}
fn obj(items: &[(&str, Value)]) -> Value {
    Object(
        items
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
    )
}

#[test]
fn mixed_nats_and_json_layout() {
    let c = parse(
        r#"{
        "listen": "0.0.0.0:4222",
        debug off # top level
        // allow mixed syntax
        accounts {
            demo: { users: [ {user: a, permissions: { publish: ["events.*", "logs.>"] } },
                              {user: b}
                            ] }
        }
        'key with punctuation:=' = nested;
    }"#,
    )
    .unwrap();
    assert_eq!(c["debug"], Bool(false));
    assert_eq!(c["key with punctuation:="], string("nested"));
    assert_eq!(
        c["accounts"],
        obj(&[(
            "demo",
            obj(&[(
                "users",
                Array(vec![
                    obj(&[
                        ("user", string("a")),
                        (
                            "permissions",
                            obj(&[("publish", Array(vec![string("events.*"), string("logs.>")]))])
                        )
                    ]),
                    obj(&[("user", string("b"))]),
                ])
            )])
        )])
    );
}

#[test]
fn comments_only_between_tokens() {
    let c=parse("url = nats://localhost:4222/abc#tail // trailing\nroute = one//two\nraw: a#b\nx [hello,\n # removed\n world, ]").unwrap();
    assert_eq!(c["url"], string("nats://localhost:4222/abc#tail"));
    assert_eq!(c["raw"], string("a#b"));
    assert_eq!(c["route"], string("one//two"));
    assert_eq!(c["x"], Array(vec![string("hello"), string("world")]));
}

#[test]
fn quoted_escaped_and_binary_strings() {
    let c = parse(
        r#"
        a: '\n\x41$not_a_reference'
        b: "a\nb\r\t\"\\\x21"
        c: "$not_a_reference"
        d: \x24missing
        e: \xc3\xa9
        f: \xe9
        g: ""
        h: ''
        i: \x74rue
        j: "123"
        k: $2a$example
    "#,
    )
    .unwrap();
    for (key, s) in [
        ("a", r"\n\x41$not_a_reference"),
        ("b", "a\nb\r\t\"\\!"),
        ("c", "$not_a_reference"),
        ("d", "$missing"),
        ("e", "é"),
        ("g", ""),
        ("h", ""),
        ("i", "true"),
        ("j", "123"),
        ("k", "$2a$example"),
    ] {
        assert_eq!(c[key], string(s));
    }
    assert_eq!(c["f"], Bytes(vec![0xe9]));
}

#[test]
fn block_terminates_only_on_its_own_line() {
    let c = parse("message: (\nline(x)\n) inner\n  )\n)\nport: 4222").unwrap();
    assert_eq!(c["message"], string("\nline(x)\n) inner\n  )\n"));
    assert_eq!(c["port"], Integer(4222));
    assert!(parse("x: (x)").is_err());
}

#[test]
fn bool_aliases_are_case_insensitive() {
    let c = parse("a: [on, Yes, TRUE, off, FALSE, no, yeah, 'true']").unwrap();
    assert_eq!(
        c["a"],
        Array(vec![
            Bool(true),
            Bool(true),
            Bool(true),
            Bool(false),
            Bool(false),
            Bool(false),
            string("yeah"),
            string("true")
        ])
    );
}

#[test]
fn decimal_and_binary_sizes_and_limits() {
    for (i, u) in ["k", "m", "g", "t", "p", "e"].into_iter().enumerate() {
        for suffix in ["", "b", "I", "iB"] {
            let base: i64 = if suffix.is_empty() { 1000 } else { 1024 };
            let expected = base.pow((i + 1) as u32);
            let c = parse(&format!(
                "x: 1{u}{suffix}; y: -1{}{suffix}",
                u.to_uppercase()
            ))
            .unwrap();
            assert_eq!(c["x"], Integer(expected));
            assert_eq!(c["y"], Integer(-expected));
        }
    }
    assert_eq!(
        parse("x:-9223372036854775808").unwrap()["x"],
        Integer(i64::MIN)
    );
    assert_eq!(
        parse("x:9223372036854775807").unwrap()["x"],
        Integer(i64::MAX)
    );
    for n in [
        "9223372036854775808",
        "-9223372036854775809",
        "10e",
        "-10EiB",
    ] {
        assert!(parse(&format!("x: {n}")).is_err());
    }
}

#[test]
fn strings_starting_with_a_digit_are_not_scaled() {
    for text in [
        "0K1abc",
        "3xyz",
        "5e7bcd-abc",
        "4e2abc",
        "8m4dwr",
        "1h",
        "500ms",
        "-1k2abc",
        "12345xyz",
        "127.0.0.1:4222",
        "0.0.0.0:-1",
    ] {
        assert_eq!(
            parse(&format!("value = {text}")).unwrap()["value"],
            string(text)
        );
    }
}

#[test]
fn floats_and_calendar_validation() {
    let c = parse("x: 1.25; y: -3.5; z: 2000-02-29T23:59:59Z").unwrap();
    assert_eq!(c["x"], Float(1.25));
    assert_eq!(c["y"], Float(-3.5));
    assert_eq!(c["z"], DateTime("2000-02-29T23:59:59Z".into()));
    for bad in [
        ".5",
        "-.5",
        "3.",
        "4.0s",
        "-",
        "-abc",
        "2023-02-29T00:00:00Z",
        "1900-02-29T00:00:00Z",
        "2001-00-30T00:00:00Z",
        "2024-04-31T00:00:00Z",
        "2024-04-01T25:00:00Z",
        "2024-04-01",
    ] {
        assert!(parse(&format!("x: {bad}")).is_err(), "{bad}");
    }
}

#[test]
fn references_walk_maps_not_arrays() {
    let c = parse_with_checks("v: outer\nlist: [ {v: inner, a: [$v] }, $v ]\nlast: $list").unwrap();
    let expected = Array(vec![
        obj(&[("v", string("inner")), ("a", Array(vec![string("inner")]))]),
        string("outer"),
    ]);
    assert_eq!(c.values["list"], expected);
    assert_eq!(c.values["last"], expected);
    assert!(c.tokens["v"].used_variable);
    assert!(c.tokens["list"].used_variable);
    assert!(!c.tokens["last"].used_variable);
    assert_eq!((c.tokens["v"].line, c.tokens["v"].position), (1, 0));
    assert_eq!((c.tokens["last"].line, c.tokens["last"].position), (3, 1));
    let Children::Array(array) = &c.tokens["last"].children else {
        panic!()
    };
    let Children::Map(map) = &array[0].children else {
        panic!()
    };
    assert!(map["v"].used_variable);
}

#[test]
fn used_options_are_not_removed_with_referenced_helpers() {
    let checked = parse_with_checks(
        "P: 4222\nport: $P\nhttp_port: $port\nunknown: 12\nobj {temp: a, name: $temp}",
    )
    .unwrap();
    assert_eq!(checked.values["P"], Integer(4222));
    let c = checked.into_effective_map(|k| matches!(k, "port" | "http_port" | "obj" | "name"));
    assert_eq!(c["port"], Integer(4222));
    assert_eq!(c["http_port"], Integer(4222));
    assert_eq!(c["unknown"], Integer(12));
    assert!(!c.contains_key("P"));
    assert_eq!(c["obj"], obj(&[("name", string("a"))]));
}

#[test]
fn supplied_environment_is_typed_and_scoped() {
    let lookup = |key: &str| {
        Some(
            match key {
                "LIMIT" => "1MiB",
                "YES" => "true",
                "NAME" => "'true'",
                "OBJECT" => "{ enabled: $YES }",
                "CHAIN" => "$LIMIT",
                "V" => "env",
                _ => return None,
            }
            .to_owned(),
        )
    };
    let c = parse_with_env(
        "before:$V; V: local; after:$V; payload:$CHAIN; obj:$OBJECT; text:$NAME",
        lookup,
    )
    .unwrap();
    assert_eq!(c.values["before"], string("env"));
    assert_eq!(c.values["after"], string("local"));
    assert_eq!(c.values["payload"], Integer(1 << 20));
    assert_eq!(c.values["obj"], obj(&[("enabled", Bool(true))]));
    assert_eq!(c.values["text"], string("true"));
    assert!(parse_with_env("x:$UNKNOWN", lookup).is_err());
    assert!(parse_with_env("a:$LATER; LATER:ok", lookup).is_err());
}

#[test]
fn cycle_in_environment_errors_instead_of_recursing() {
    let e =
        parse_with_env("x:$A", |k| Some(if k == "A" { "$B" } else { "$A" }.into())).unwrap_err();
    assert!(e.message.contains("cycle"));
}

struct Tree(PathBuf);
impl Tree {
    fn new() -> Self {
        static NUM: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "nats-conf-{}-{}",
            std::process::id(),
            NUM.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }
    fn write(&self, file: &str, contents: &str) -> PathBuf {
        let path = self.0.join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, contents).unwrap();
        path
    }
}
impl Drop for Tree {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn nested_relative_includes_and_source_metadata() {
    let tree = Tree::new();
    let input = tree.write(
        "server.conf",
        "x: 1\nINCLUDE 'nested/site a.conf'\nobj {include nested/site.conf}\nx: 4",
    );
    tree.write("nested/site a.conf", "x: 2\ninclude ./common.conf\ny: $x");
    tree.write("nested/site.conf", "include \"common.conf\"\ncopy: $name");
    let common = tree.write("nested/common.conf", "# comment\nname: west");
    let c = parse_file_with_checks(&input).unwrap();
    assert_eq!(c.values["x"], Integer(4));
    assert_eq!(c.values["y"], Integer(2));
    assert_eq!(
        c.values["obj"],
        obj(&[("name", string("west")), ("copy", string("west"))])
    );
    assert_eq!(c.tokens["x"].source_file, input);
    assert_eq!(c.tokens["name"].source_file, common);
    assert_eq!((c.tokens["name"].line, c.tokens["name"].position), (2, 1));
}

#[test]
fn includes_are_not_arbitrary_text_substitution() {
    let tree = Tree::new();
    let input = tree.write("server.conf", "outer: demo\ninclude child.conf");
    tree.write("child.conf", "x: $outer");
    assert!(nats_conf::parse_file_with_env(&input, |_| None).is_err());
    let input = tree.write("server.conf", "include: normal\n'include': ordinary");
    assert_eq!(parse_file(input).unwrap()["include"], string("ordinary"));
}

#[test]
fn include_cycle_missing_file_and_error_provenance() {
    let tree = Tree::new();
    let input = tree.write("a.conf", "include b.conf");
    assert!(parse_file(&input)
        .unwrap_err()
        .to_string()
        .contains("b.conf"));
    tree.write("b.conf", "include ./a.conf");
    assert!(parse_file(&input).unwrap_err().message.contains("cycle"));
    tree.write("b.conf", "port: 3\nmissing");
    let error = parse_file(&input).unwrap_err();
    assert_eq!(error.source_file, input);
    assert!(error.message.contains("b.conf:2:"));
}

#[test]
fn reject_invalid_structure_and_incomplete_escapes() {
    for input in [
        "missing",
        "    dangling  \n",
        "x: 'unfinished",
        "x: \"unfinished",
        "x: [a b]",
        "x: [a,,b]",
        "x: [a;b]",
        "x: [",
        "x: {",
        "x: {a: ok",
        "x: 1 y: 2",
        "x: (unfinished",
        "include [a]",
        "include 1file",
        "include {file}",
        r"x:\y",
        r"x:\x",
        r"x:\xa",
        r#"x:"\xyo""#,
    ] {
        assert!(parse(input).is_err(), "{input}");
    }
}

#[test]
fn empty_documents_wrappers_and_shadowing() {
    for text in ["", "\n  \n", "// hi\n# ok\n", "{}", "{ #comment\n }"] {
        assert_eq!(parse(text).unwrap(), Map::new());
    }
    let c = parse("{\n { x: old }\n}\nx: new\n}").unwrap();
    assert_eq!(c["x"], string("new"));
}

#[test]
fn canonical_bytes_match_go_html_escaping_and_number_format() {
    let map=parse("z: [true, 'x&<>', -0.0, 0.0000001, 1000000000000000000000.0 ]\na: { text: \"\\n\\t\\x00\", time: 2016-05-04T18:53:41Z }").unwrap();
    assert_eq!(String::from_utf8(digest_input(&map).unwrap()).unwrap(),
        "{\"a\":{\"text\":\"\\n\\t\\u0000\",\"time\":\"2016-05-04T18:53:41Z\"},\"z\":[true,\"x\\u0026\\u003c\\u003e\",-0,1e-7,1e+21]}\n");
    assert!(digest_input(&Map::from([("invalid".into(), Float(f64::INFINITY))])).is_err());
}

#[test]
fn excessive_depth_is_rejected() {
    let input = format!("a: {}true{}", "[".repeat(72), "]".repeat(72));
    assert!(parse(&input).unwrap_err().message.contains("too deep"));
}
