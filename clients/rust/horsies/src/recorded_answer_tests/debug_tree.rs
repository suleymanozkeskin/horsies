//! The `Debug` text of a value as a tree. Each public type of the client derives `Debug`, so one reader of that text
//! gives the neutral form of every outcome, and a new member or variant shows itself with no code of its own.

use std::iter::Peekable;
use std::str::Chars;

/// One value of a `Debug` text.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Tree {
    /// A quoted text.
    Text(String),
    /// A token with no parts: a number, `true`, a time, a duration, a unit variant.
    Token(String),
    /// `Name { member: value, .. }`.
    Record(String, Vec<(String, Tree)>),
    /// `Name(value, ..)`. A tuple has an empty name.
    Tuple(String, Vec<Tree>),
    /// `[value, ..]`.
    List(Vec<Tree>),
    /// `{key: value, ..}`.
    Map(Vec<(Tree, Tree)>),
}

/// The tree of `text`. A text of another form is a fault of the test.
pub(super) fn tree_of(text: &str) -> Tree {
    let mut reader = Reader {
        rest: text.chars().peekable(),
        text,
    };
    let tree = reader.value();
    assert_eq!(
        reader.rest.next(),
        None,
        "a rest follows the value in {text}"
    );
    tree
}

struct Reader<'a> {
    rest: Peekable<Chars<'a>>,
    text: &'a str,
}

impl Reader<'_> {
    fn spaces(&mut self) {
        while self.rest.next_if(|one| one.is_whitespace()).is_some() {}
    }

    /// Whether `wanted` is next; it is taken.
    fn takes(&mut self, wanted: char) -> bool {
        self.spaces();
        self.rest.next_if_eq(&wanted).is_some()
    }

    fn expects(&mut self, wanted: char) {
        assert!(
            self.takes(wanted),
            "no {wanted:?} where one is due in {}",
            self.text
        );
    }

    fn value(&mut self) -> Tree {
        self.spaces();
        match self.rest.peek() {
            Some('"') => Tree::Text(self.quoted('"')),
            Some('\'') => Tree::Text(self.quoted('\'')),
            Some('[') => {
                self.expects('[');
                Tree::List(self.items(']'))
            }
            Some('{') => {
                self.expects('{');
                Tree::Map(self.entries())
            }
            Some(_) => self.named(),
            None => panic!("a value is due at the end of {}", self.text),
        }
    }

    /// A token, and the parts that follow it.
    fn named(&mut self) -> Tree {
        let mut name = String::new();
        while let Some(one) = self.rest.next_if(|one| !" ,(){}[]\"".contains(*one)) {
            name.push(one);
        }
        if name.starts_with("PhantomData<") {
            self.skip_type();
            return Tree::Token("PhantomData".to_owned());
        }
        if self.rest.next_if_eq(&'(').is_some() {
            return Tree::Tuple(name, self.items(')'));
        }
        let mut ahead = self.rest.clone();
        if !name.is_empty() && ahead.next() == Some(' ') && ahead.next() == Some('{') {
            self.expects('{');
            return Tree::Record(name, self.members());
        }
        assert!(!name.is_empty(), "a value is due in {}", self.text);
        Tree::Token(name)
    }

    /// Skips the rest of a type (`PhantomData<fn() -> i64>`): up to the end of the member that it stands in.
    fn skip_type(&mut self) {
        let mut open = 0_u32;
        while let Some(one) = self.rest.peek() {
            match one {
                '(' | '[' | '{' => open += 1,
                ')' | ']' | '}' | ',' if open == 0 => return,
                ')' | ']' | '}' => open -= 1,
                _ => {}
            }
            let _part_of_the_type = self.rest.next();
        }
    }

    /// The values up to `end`, which is taken.
    fn items(&mut self, end: char) -> Vec<Tree> {
        let mut items = Vec::new();
        while !self.takes(end) {
            items.push(self.value());
            let _last_has_no_comma = self.takes(',');
        }
        items
    }

    fn entries(&mut self) -> Vec<(Tree, Tree)> {
        let mut entries = Vec::new();
        while !self.takes('}') {
            let key = self.value();
            self.expects(':');
            entries.push((key, self.value()));
            let _last_has_no_comma = self.takes(',');
        }
        entries
    }

    fn members(&mut self) -> Vec<(String, Tree)> {
        let mut members = Vec::new();
        while !self.takes('}') {
            self.spaces();
            let mut name = String::new();
            while let Some(one) = self.rest.next_if(|one| *one != ':') {
                name.push(one);
            }
            self.expects(':');
            members.push((name, self.value()));
            let _last_has_no_comma = self.takes(',');
        }
        members
    }

    /// The text up to the closing `quote`, with its escapes read.
    fn quoted(&mut self, quote: char) -> String {
        self.expects(quote);
        let mut text = String::new();
        loop {
            match self.rest.next() {
                None => panic!("a quoted text has no end in {}", self.text),
                Some(one) if one == quote => return text,
                Some('\\') => text.push(self.escaped()),
                Some(one) => text.push(one),
            }
        }
    }

    fn escaped(&mut self) -> char {
        match self.rest.next() {
            Some('n') => '\n',
            Some('r') => '\r',
            Some('t') => '\t',
            Some('0') => '\0',
            Some('u') => {
                self.expects('{');
                let mut digits = String::new();
                while let Some(one) = self.rest.next_if(|one| *one != '}') {
                    digits.push(one);
                }
                self.expects('}');
                let code = u32::from_str_radix(&digits, 16).expect("the number of a character");
                char::from_u32(code).expect("a character")
            }
            Some(one) => one,
            None => panic!("an escape has no end in {}", self.text),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::marker::PhantomData;

    use super::*;

    #[derive(Debug)]
    struct Inner {
        text: &'static str,
        at: Option<f64>,
        of: PhantomData<fn(i64) -> (i64, u8)>,
    }

    #[test]
    fn a_debug_text_reads_as_its_parts() {
        let value = (
            Inner {
                text: "a \"b\"\n, }",
                at: Some(-1.5),
                of: PhantomData,
            },
            BTreeMap::from([("k", vec![1])]),
            (),
        );
        let token = |text: &str| Tree::Token(text.to_owned());
        let some = Tree::Tuple("Some".to_owned(), vec![token("-1.5")]);
        let members = vec![
            ("text".to_owned(), Tree::Text("a \"b\"\n, }".to_owned())),
            ("at".to_owned(), some),
            ("of".to_owned(), token("PhantomData")),
        ];
        let map = vec![(Tree::Text("k".to_owned()), Tree::List(vec![token("1")]))];
        let parts = vec![
            Tree::Record("Inner".to_owned(), members),
            Tree::Map(map),
            Tree::Tuple(String::new(), Vec::new()),
        ];
        assert_eq!(
            tree_of(&format!("{value:?}")),
            Tree::Tuple(String::new(), parts)
        );
    }
}
