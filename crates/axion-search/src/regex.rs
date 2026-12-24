//! Small deterministic `std`-only regular expression engine.
//!
//! Supported syntax (a safe non-backtracking subset):
//! - literals, `.` (any char), escapes `\d \D \w \W \s \S \n \r \t` and escaped
//!   metacharacters `\. \\ \* \+ \? \( \) \[ \] \{ \} \| \^ \$ \-`
//! - character classes `[abc]`, ranges `[a-z]`, negated `[^...]` with escapes
//! - anchors `^` (start of text) and `$` (end of text)
//! - grouping `(...)` and alternation `|`
//! - repetition `*`, `+`, `?`, `{m}`, `{m,}`, `{m,n}` (bounds <= 1000)
//!
//! Backreferences, look-around, lazy quantifiers, and inline flags are rejected.
//! Matching uses a Thompson NFA with bounded expanded size, so runs are linear in
//! input length and never backtrack exponentially.

use crate::types::{Result, SearchError};

const MAX_PATTERN_CHARS: usize = 4096;
const MAX_DEPTH: usize = 64;
const MAX_INSTS: usize = 8192;
const MAX_REPEAT: usize = 1000;

#[derive(Debug, Clone, PartialEq, Eq)]
enum ClassItem {
    Char(char),
    Range(char, char),
    Digit,
    NotDigit,
    Word,
    NotWord,
    Space,
    NotSpace,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum CharMatcher {
    Literal(char),
    Any,
    Class {
        negated: bool,
        items: Vec<ClassItem>,
    },
}

fn fold_char(ch: char) -> char {
    ch.to_lowercase().next().unwrap_or(ch)
}

fn chars_equal(a: char, b: char, case_insensitive: bool) -> bool {
    if case_insensitive {
        a.to_lowercase().eq(b.to_lowercase())
    } else {
        a == b
    }
}

impl ClassItem {
    fn matches(&self, ch: char, case_insensitive: bool) -> bool {
        match self {
            ClassItem::Char(c) => chars_equal(ch, *c, case_insensitive),
            ClassItem::Range(lo, hi) => {
                if case_insensitive {
                    let folded = fold_char(ch);
                    folded >= fold_char(*lo) && folded <= fold_char(*hi)
                } else {
                    ch >= *lo && ch <= *hi
                }
            }
            ClassItem::Digit => ch.is_numeric(),
            ClassItem::NotDigit => !ch.is_numeric(),
            ClassItem::Word => ch.is_alphanumeric() || ch == '_',
            ClassItem::NotWord => !(ch.is_alphanumeric() || ch == '_'),
            ClassItem::Space => ch.is_whitespace(),
            ClassItem::NotSpace => !ch.is_whitespace(),
        }
    }
}

impl CharMatcher {
    fn matches(&self, ch: char, case_insensitive: bool) -> bool {
        match self {
            CharMatcher::Literal(c) => chars_equal(ch, *c, case_insensitive),
            CharMatcher::Any => true,
            CharMatcher::Class { negated, items } => {
                let hit = items.iter().any(|item| item.matches(ch, case_insensitive));
                hit != *negated
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Ast {
    Empty,
    Literal(char),
    Any,
    Class {
        negated: bool,
        items: Vec<ClassItem>,
    },
    AnchorStart,
    AnchorEnd,
    Concat(Vec<Ast>),
    Alt(Vec<Ast>),
    Repeat {
        node: Box<Ast>,
        min: usize,
        max: Option<usize>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Inst {
    Char(CharMatcher, usize),
    Split(usize, usize),
    Jump(usize),
    AnchorStart(usize),
    AnchorEnd(usize),
    Match,
}

#[derive(Debug, Clone, Copy)]
struct Dangling {
    idx: usize,
    slot: u8,
}

struct Frag {
    start: usize,
    outs: Vec<Dangling>,
}

enum ClassAtom {
    Char(char),
    Item(ClassItem),
}

struct Parser {
    chars: Vec<char>,
    pos: usize,
}

impl Parser {
    fn peek(&self) -> Option<char> {
        self.chars.get(self.pos).copied()
    }

    fn next(&mut self) -> Option<char> {
        let ch = self.peek()?;
        self.pos += 1;
        Some(ch)
    }

    fn eat(&mut self, expected: char) -> bool {
        if self.peek() == Some(expected) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn parse_alt(&mut self, depth: usize) -> Result<Ast> {
        if depth > MAX_DEPTH {
            return Err(SearchError::InvalidQuery(
                "regex nesting depth limit exceeded".to_string(),
            ));
        }
        let mut branches = vec![self.parse_concat(depth)?];
        while self.eat('|') {
            branches.push(self.parse_concat(depth)?);
        }
        if branches.len() == 1 {
            Ok(branches.pop().unwrap())
        } else {
            Ok(Ast::Alt(branches))
        }
    }

    fn parse_concat(&mut self, depth: usize) -> Result<Ast> {
        let mut nodes = Vec::new();
        while let Some(ch) = self.peek() {
            if ch == ')' || ch == '|' {
                break;
            }
            let atom = self.parse_atom(depth)?;
            nodes.push(self.parse_quantifier(atom)?);
        }
        match nodes.len() {
            0 => Ok(Ast::Empty),
            1 => Ok(nodes.pop().unwrap()),
            _ => Ok(Ast::Concat(nodes)),
        }
    }

    fn parse_atom(&mut self, depth: usize) -> Result<Ast> {
        let Some(ch) = self.next() else {
            return Err(SearchError::InvalidQuery(
                "unexpected end of regex pattern".to_string(),
            ));
        };
        match ch {
            '(' => {
                let inner = self.parse_alt(depth + 1)?;
                if !self.eat(')') {
                    return Err(SearchError::InvalidQuery(
                        "unclosed '(' in regex pattern".to_string(),
                    ));
                }
                Ok(inner)
            }
            '[' => self.parse_class(),
            '.' => Ok(Ast::Any),
            '^' => Ok(Ast::AnchorStart),
            '$' => Ok(Ast::AnchorEnd),
            '\\' => match self.parse_escape()? {
                ClassAtom::Char(c) => Ok(Ast::Literal(c)),
                ClassAtom::Item(item) => Ok(Ast::Class {
                    negated: false,
                    items: vec![item],
                }),
            },
            '*' | '+' | '?' | '{' | '}' | ']' => Err(SearchError::InvalidQuery(format!(
                "unexpected '{ch}' in regex pattern"
            ))),
            ')' => Err(SearchError::InvalidQuery(
                "unmatched ')' in regex pattern".to_string(),
            )),
            other => Ok(Ast::Literal(other)),
        }
    }

    fn parse_quantifier(&mut self, mut node: Ast) -> Result<Ast> {
        let quantifier = match self.peek() {
            Some('*') => {
                self.pos += 1;
                Some((0usize, None))
            }
            Some('+') => {
                self.pos += 1;
                Some((1usize, None))
            }
            Some('?') => {
                self.pos += 1;
                Some((0usize, Some(1usize)))
            }
            Some('{') => {
                self.pos += 1;
                Some(self.parse_brace_quantifier()?)
            }
            _ => None,
        };
        let Some((min, max)) = quantifier else {
            return Ok(node);
        };
        if matches!(self.peek(), Some('*' | '+' | '?' | '{')) {
            return Err(SearchError::InvalidQuery(
                "multiple quantifiers in regex pattern".to_string(),
            ));
        }
        node = Ast::Repeat {
            node: Box::new(node),
            min,
            max,
        };
        Ok(node)
    }

    fn parse_brace_quantifier(&mut self) -> Result<(usize, Option<usize>)> {
        let min = self.parse_repeat_bound()?;
        if self.eat('}') {
            return Ok((min, Some(min)));
        }
        if !self.eat(',') {
            return Err(SearchError::InvalidQuery(
                "expected ',' or '}' in regex repetition".to_string(),
            ));
        }
        if self.eat('}') {
            return Ok((min, None));
        }
        let max = self.parse_repeat_bound()?;
        if !self.eat('}') {
            return Err(SearchError::InvalidQuery(
                "unclosed '{' repetition in regex pattern".to_string(),
            ));
        }
        if max < min {
            return Err(SearchError::InvalidQuery(format!(
                "regex repetition range {{{min},{max}}} is inverted"
            )));
        }
        Ok((min, Some(max)))
    }

    fn parse_repeat_bound(&mut self) -> Result<usize> {
        let start = self.pos;
        let mut value = 0usize;
        while let Some(ch) = self.peek() {
            if !ch.is_ascii_digit() {
                break;
            }
            self.pos += 1;
            value = value
                .checked_mul(10)
                .and_then(|v| v.checked_add((ch as u8 - b'0') as usize))
                .ok_or_else(|| {
                    SearchError::InvalidQuery("regex repetition bound overflow".to_string())
                })?;
            if value > MAX_REPEAT {
                return Err(SearchError::InvalidQuery(format!(
                    "regex repetition bound exceeds maximum {MAX_REPEAT}"
                )));
            }
        }
        if self.pos == start {
            return Err(SearchError::InvalidQuery(
                "expected number in regex repetition".to_string(),
            ));
        }
        Ok(value)
    }

    fn parse_escape(&mut self) -> Result<ClassAtom> {
        let Some(ch) = self.next() else {
            return Err(SearchError::InvalidQuery(
                "trailing '\\' in regex pattern".to_string(),
            ));
        };
        let item = match ch {
            'd' => ClassItem::Digit,
            'D' => ClassItem::NotDigit,
            'w' => ClassItem::Word,
            'W' => ClassItem::NotWord,
            's' => ClassItem::Space,
            'S' => ClassItem::NotSpace,
            'n' => return Ok(ClassAtom::Char('\n')),
            'r' => return Ok(ClassAtom::Char('\r')),
            't' => return Ok(ClassAtom::Char('\t')),
            '\\' | '.' | '*' | '+' | '?' | '(' | ')' | '[' | ']' | '{' | '}' | '|' | '^' | '$'
            | '-' => return Ok(ClassAtom::Char(ch)),
            other => {
                return Err(SearchError::InvalidQuery(format!(
                    "unsupported regex escape \\{other}"
                )))
            }
        };
        Ok(ClassAtom::Item(item))
    }

    fn parse_class(&mut self) -> Result<Ast> {
        let negated = self.eat('^');
        let mut items = Vec::new();
        if self.peek().is_none() || self.peek() == Some(']') {
            return Err(SearchError::InvalidQuery(
                "empty or unclosed character class in regex pattern".to_string(),
            ));
        }
        loop {
            let Some(ch) = self.peek() else {
                return Err(SearchError::InvalidQuery(
                    "unclosed '[' in regex pattern".to_string(),
                ));
            };
            if ch == ']' {
                self.pos += 1;
                break;
            }
            let atom = if ch == '\\' {
                self.pos += 1;
                self.parse_escape()?
            } else {
                self.pos += 1;
                ClassAtom::Char(ch)
            };
            match atom {
                ClassAtom::Item(item) => items.push(item),
                ClassAtom::Char(lo) => {
                    if self.peek() == Some('-')
                        && self.chars.get(self.pos + 1).is_some_and(|c| *c != ']')
                    {
                        self.pos += 1;
                        let Some(next) = self.next() else {
                            return Err(SearchError::InvalidQuery(
                                "unclosed character class in regex pattern".to_string(),
                            ));
                        };
                        let hi =
                            match next {
                                '\\' => match self.parse_escape()? {
                                    ClassAtom::Char(c) => c,
                                    ClassAtom::Item(_) => return Err(SearchError::InvalidQuery(
                                        "character class range endpoint must be a single character"
                                            .to_string(),
                                    )),
                                },
                                c => c,
                            };
                        if hi < lo {
                            return Err(SearchError::InvalidQuery(format!(
                                "character class range {lo}-{hi} is inverted"
                            )));
                        }
                        items.push(ClassItem::Range(lo, hi));
                    } else {
                        items.push(ClassItem::Char(lo));
                    }
                }
            }
        }
        Ok(Ast::Class { negated, items })
    }
}

struct Compiler {
    insts: Vec<Inst>,
}

impl Compiler {
    fn emit(&mut self, inst: Inst) -> Result<usize> {
        if self.insts.len() >= MAX_INSTS {
            return Err(SearchError::InvalidQuery(format!(
                "regex pattern is too large (state limit {MAX_INSTS})"
            )));
        }
        let idx = self.insts.len();
        self.insts.push(inst);
        Ok(idx)
    }

    fn patch(&mut self, outs: &[Dangling], target: usize) {
        for dangling in outs {
            match &mut self.insts[dangling.idx] {
                Inst::Char(_, next)
                | Inst::Jump(next)
                | Inst::AnchorStart(next)
                | Inst::AnchorEnd(next) => *next = target,
                Inst::Split(a, b) => {
                    if dangling.slot == 0 {
                        *a = target;
                    } else {
                        *b = target;
                    }
                }
                Inst::Match => {}
            }
        }
    }

    fn compile_copies(&mut self, node: &Ast, copies: usize) -> Result<Option<Frag>> {
        let mut acc: Option<Frag> = None;
        for _ in 0..copies {
            let next = self.compile(node)?;
            acc = Some(match acc {
                None => next,
                Some(mut cur) => {
                    self.patch(&cur.outs, next.start);
                    cur.outs = next.outs;
                    cur
                }
            });
        }
        Ok(acc)
    }

    fn compile(&mut self, ast: &Ast) -> Result<Frag> {
        match ast {
            Ast::Empty => {
                let idx = self.emit(Inst::Jump(usize::MAX))?;
                Ok(Frag {
                    start: idx,
                    outs: vec![Dangling { idx, slot: 0 }],
                })
            }
            Ast::Literal(c) => {
                let idx = self.emit(Inst::Char(CharMatcher::Literal(*c), usize::MAX))?;
                Ok(Frag {
                    start: idx,
                    outs: vec![Dangling { idx, slot: 0 }],
                })
            }
            Ast::Any => {
                let idx = self.emit(Inst::Char(CharMatcher::Any, usize::MAX))?;
                Ok(Frag {
                    start: idx,
                    outs: vec![Dangling { idx, slot: 0 }],
                })
            }
            Ast::Class { negated, items } => {
                let matcher = CharMatcher::Class {
                    negated: *negated,
                    items: items.clone(),
                };
                let idx = self.emit(Inst::Char(matcher, usize::MAX))?;
                Ok(Frag {
                    start: idx,
                    outs: vec![Dangling { idx, slot: 0 }],
                })
            }
            Ast::AnchorStart => {
                let idx = self.emit(Inst::AnchorStart(usize::MAX))?;
                Ok(Frag {
                    start: idx,
                    outs: vec![Dangling { idx, slot: 0 }],
                })
            }
            Ast::AnchorEnd => {
                let idx = self.emit(Inst::AnchorEnd(usize::MAX))?;
                Ok(Frag {
                    start: idx,
                    outs: vec![Dangling { idx, slot: 0 }],
                })
            }
            Ast::Concat(nodes) => {
                let mut acc: Option<Frag> = None;
                for node in nodes {
                    let next = self.compile(node)?;
                    acc = Some(match acc {
                        None => next,
                        Some(mut cur) => {
                            self.patch(&cur.outs, next.start);
                            cur.outs = next.outs;
                            cur
                        }
                    });
                }
                match acc {
                    Some(frag) => Ok(frag),
                    None => {
                        let idx = self.emit(Inst::Jump(usize::MAX))?;
                        Ok(Frag {
                            start: idx,
                            outs: vec![Dangling { idx, slot: 0 }],
                        })
                    }
                }
            }
            Ast::Alt(branches) => {
                let mut compiled = Vec::with_capacity(branches.len());
                for branch in branches {
                    compiled.push(self.compile(branch)?);
                }
                let Some(last) = compiled.pop() else {
                    return Err(SearchError::InvalidQuery(
                        "empty alternation in regex pattern".to_string(),
                    ));
                };
                let mut start = last.start;
                let mut outs = last.outs;
                for frag in compiled.into_iter().rev() {
                    let split = self.emit(Inst::Split(frag.start, start))?;
                    start = split;
                    outs.extend(frag.outs);
                }
                Ok(Frag { start, outs })
            }
            Ast::Repeat { node, min, max } => match max {
                None => {
                    let prefix = self.compile_copies(node, *min)?;
                    let body = self.compile(node)?;
                    let split = self.emit(Inst::Split(body.start, usize::MAX))?;
                    self.patch(&body.outs, split);
                    let star = Frag {
                        start: split,
                        outs: vec![Dangling {
                            idx: split,
                            slot: 1,
                        }],
                    };
                    Ok(match prefix {
                        None => star,
                        Some(mut cur) => {
                            self.patch(&cur.outs, star.start);
                            cur.outs = star.outs;
                            cur
                        }
                    })
                }
                Some(max) => {
                    if max < min {
                        return Err(SearchError::InvalidQuery(
                            "regex repetition range is inverted".to_string(),
                        ));
                    }
                    let mut acc = self.compile_copies(node, *min)?;
                    for _ in *min..*max {
                        let body = self.compile(node)?;
                        let split = self.emit(Inst::Split(body.start, usize::MAX))?;
                        let mut outs = body.outs;
                        outs.push(Dangling {
                            idx: split,
                            slot: 1,
                        });
                        let optional = Frag { start: split, outs };
                        acc = Some(match acc {
                            None => optional,
                            Some(mut cur) => {
                                self.patch(&cur.outs, optional.start);
                                cur.outs = optional.outs;
                                cur
                            }
                        });
                    }
                    match acc {
                        Some(frag) => Ok(frag),
                        None => {
                            let idx = self.emit(Inst::Jump(usize::MAX))?;
                            Ok(Frag {
                                start: idx,
                                outs: vec![Dangling { idx, slot: 0 }],
                            })
                        }
                    }
                }
            },
        }
    }
}

/// A compiled deterministic regular expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Regex {
    insts: Vec<Inst>,
    start: usize,
    case_insensitive: bool,
}

impl Regex {
    /// Compiles a case-sensitive regular expression.
    pub fn compile(pattern: &str) -> Result<Self> {
        Self::compile_with(pattern, false)
    }

    /// Compiles a regular expression, optionally folding case Unicode-aware.
    pub fn compile_with(pattern: &str, case_insensitive: bool) -> Result<Self> {
        if pattern.is_empty() {
            return Err(SearchError::InvalidQuery(
                "regex pattern must not be empty".to_string(),
            ));
        }
        let chars: Vec<char> = pattern.chars().collect();
        if chars.len() > MAX_PATTERN_CHARS {
            return Err(SearchError::InvalidQuery(format!(
                "regex pattern exceeds {MAX_PATTERN_CHARS} characters"
            )));
        }
        let mut parser = Parser { chars, pos: 0 };
        let ast = parser.parse_alt(0)?;
        if parser.pos != parser.chars.len() {
            return Err(SearchError::InvalidQuery(format!(
                "unexpected '{}' in regex pattern",
                parser.chars[parser.pos]
            )));
        }
        let mut compiler = Compiler { insts: Vec::new() };
        let frag = compiler.compile(&ast)?;
        let match_idx = compiler.emit(Inst::Match)?;
        compiler.patch(&frag.outs, match_idx);
        Ok(Self {
            insts: compiler.insts,
            start: frag.start,
            case_insensitive,
        })
    }

    pub fn is_case_insensitive(&self) -> bool {
        self.case_insensitive
    }

    fn closure(&self, seeds: &[usize], pos: usize, len: usize) -> Vec<usize> {
        let mut seen = vec![false; self.insts.len()];
        let mut stack = Vec::new();
        for &seed in seeds {
            if seed < seen.len() && !seen[seed] {
                seen[seed] = true;
                stack.push(seed);
            }
        }
        let mut active = Vec::new();
        while let Some(idx) = stack.pop() {
            match &self.insts[idx] {
                Inst::Jump(target) => {
                    if *target < seen.len() && !seen[*target] {
                        seen[*target] = true;
                        stack.push(*target);
                    }
                }
                Inst::Split(a, b) => {
                    for target in [*b, *a] {
                        if target < seen.len() && !seen[target] {
                            seen[target] = true;
                            stack.push(target);
                        }
                    }
                }
                Inst::AnchorStart(target) => {
                    if pos == 0 && *target < seen.len() && !seen[*target] {
                        seen[*target] = true;
                        stack.push(*target);
                    }
                }
                Inst::AnchorEnd(target) => {
                    if pos == len && *target < seen.len() && !seen[*target] {
                        seen[*target] = true;
                        stack.push(*target);
                    }
                }
                _ => active.push(idx),
            }
        }
        active.sort_unstable();
        active
    }

    /// Returns true when the pattern matches anywhere in `text`.
    pub fn is_match(&self, text: &str) -> bool {
        let chars: Vec<char> = text.chars().collect();
        let len = chars.len();
        let mut current = self.closure(&[self.start], 0, len);
        for pos in 0..=len {
            if current
                .iter()
                .any(|&idx| matches!(self.insts[idx], Inst::Match))
            {
                return true;
            }
            if pos == len {
                break;
            }
            let ch = chars[pos];
            let mut next = Vec::with_capacity(current.len() + 1);
            // Unanchored search: a fresh match may begin at the next character.
            next.push(self.start);
            for &idx in &current {
                if let Inst::Char(matcher, target) = &self.insts[idx] {
                    if matcher.matches(ch, self.case_insensitive) {
                        next.push(*target);
                    }
                }
            }
            current = self.closure(&next, pos + 1, len);
        }
        false
    }
}
