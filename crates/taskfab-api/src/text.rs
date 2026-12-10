//! Text bounds and cleaning shared by the engine and its clients.

/// Cuts `text` to at most `max` bytes, on a character boundary.
pub fn truncate_utf8(text: &str, max: usize) -> &str {
    if text.len() <= max {
        return text;
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// Cuts `text` in place to at most `max` bytes, on a character boundary.
pub fn truncate_string(text: &mut String, max: usize) {
    let len = truncate_utf8(text, max).len();
    text.truncate(len);
}

/// Whether `c` is replaced by `U+FFFD` when a text is cleaned: the C0 controls other than
/// tab and line feed, DEL, the C1 controls and the bidirectional formatting characters.
pub fn is_unsafe_char(c: char) -> bool {
    (c.is_control() && c != '\t' && c != '\n')
        || matches!(
            c,
            '\u{061c}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}'
        )
}

/// Whether `c` may not appear in an actor: any control character (tab and line feed
/// included) and the bidirectional formatting characters.
pub fn is_forbidden_in_actor(c: char) -> bool {
    c.is_control() || is_unsafe_char(c)
}

/// Cleans a text that a task returns (summary, progress or error message): `\r\n` and a
/// lone `\r` become `\n`, `\t` becomes a space, and every unsafe character becomes `U+FFFD`.
/// The text is then cut to `max` bytes, on a character boundary.
pub fn clean_text(text: &str, max: usize) -> String {
    let mut out = String::with_capacity(text.len().min(max));
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        let c = match c {
            '\r' => {
                if chars.peek() == Some(&'\n') {
                    chars.next();
                }
                '\n'
            }
            '\t' => ' ',
            c if is_unsafe_char(c) => '\u{fffd}',
            c => c,
        };
        out.push(c);
        if out.len() > max {
            break;
        }
    }
    truncate_string(&mut out, max);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncation_keeps_whole_characters() {
        assert_eq!(truncate_utf8("hello", 10), "hello");
        assert_eq!(truncate_utf8("hello", 3), "hel");
        assert_eq!(truncate_utf8("héllo", 2), "h");
        assert_eq!(truncate_utf8("日本", 5), "日");
        let mut s = String::from("日本語");
        truncate_string(&mut s, 7);
        assert_eq!(s, "日本");
    }

    #[test]
    fn cleaning_replaces_controls_then_cuts() {
        assert_eq!(clean_text("a\r\nb\rc\td", 100), "a\nb\nc d");
        assert_eq!(clean_text("x\u{1b}[31m", 100), "x\u{fffd}[31m");
        assert_eq!(clean_text("\u{202e}abc", 100), "\u{fffd}abc");
        // The replacement character takes three bytes: the cut comes after it.
        assert_eq!(clean_text("ab\u{7}cd", 4), "ab");
    }

    #[test]
    fn actors_refuse_every_control() {
        assert!(is_forbidden_in_actor('\n'));
        assert!(is_forbidden_in_actor('\t'));
        assert!(is_forbidden_in_actor('\u{9b}'));
        assert!(is_forbidden_in_actor('\u{2067}'));
        assert!(!is_forbidden_in_actor('é'));
    }
}
