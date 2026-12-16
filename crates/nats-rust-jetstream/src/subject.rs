// SPDX-License-Identifier: Apache-2.0
// NATS subject language: "*" is one token; terminal ">" is one or more.
pub(crate) fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 255
        && !name.chars().any(|c| {
            c.is_whitespace() || c.is_control() || matches!(c, '.' | '*' | '>' | '/' | '\\')
        })
}
pub(crate) fn valid(subject: &str) -> bool {
    if subject.is_empty() {
        return false;
    }
    let mut tokens = subject.split('.').peekable();
    while let Some(t) = tokens.next() {
        if t == ">" {
            return tokens.peek().is_none();
        }
        if t.is_empty()
            || t != "*"
                && t.chars()
                    .any(|c| c.is_whitespace() || c.is_control() || matches!(c, '*' | '>'))
        {
            return false;
        }
    }
    true
}
pub(crate) fn matches(pattern: &str, subject: &str) -> bool {
    let mut target = subject.split('.');
    for token in pattern.split('.') {
        let Some(t) = target.next() else {
            return false;
        };
        if token == ">" {
            return true;
        }
        if token != "*" && token != t {
            return false;
        }
    }
    target.next().is_none()
}
pub(crate) fn overlaps(a: &str, b: &str) -> bool {
    let (mut a, mut b) = (a.split('.'), b.split('.'));
    loop {
        match (a.next(), b.next()) {
            (None, None) => return true,
            (None, _) | (_, None) => return false,
            (Some(">"), _) | (_, Some(">")) => return true,
            (Some("*"), _) | (_, Some("*")) => continue,
            (Some(x), Some(y)) if x == y => continue,
            _ => return false,
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn matching() {
        assert!(matches("a.*.>", "a.b.c.d"));
        assert!(!matches("a.>", "a"));
        assert!(!matches("a.*", "a.b.c"));
        assert!(!valid("a.>.b"));
        assert!(!valid("a..b"));
        assert!(!valid_name("A.B"));
        assert!(valid("foo.*.>"));
    }
    #[test]
    fn overlap() {
        for (a, b, answer) in [
            ("a.*", "a.>", true),
            ("a", "a.>", false),
            ("a.*.c", "*.x.b", false),
            ("a.*.b", "a.x.*", true),
            ("a.>", "b.>", false),
        ] {
            assert_eq!(overlaps(a, b), answer);
            assert_eq!(overlaps(b, a), answer);
        }
    }
}
