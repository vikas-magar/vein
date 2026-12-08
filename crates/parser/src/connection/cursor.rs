use crate::parser::ParseError;
use crate::token::{Span, SpannedToken, TokenKind};

pub(super) struct Cursor<'a> {
    tokens: Vec<SpannedToken<'a>>,
    position: usize,
}

impl<'a> Cursor<'a> {
    pub(super) fn new(tokens: Vec<SpannedToken<'a>>) -> Self { Self { tokens, position: 0 } }

    pub(super) fn finish(&mut self) -> Result<(), ParseError> {
        self.consume(TokenKind::Semicolon);
        self.expect(TokenKind::EOF).map(|_| ())
    }
    pub(super) fn consume_word(&mut self, word: &str) -> bool {
        if self.peek().text.eq_ignore_ascii_case(word) { self.position += 1; true } else { false }
    }
    pub(super) fn expect_word(&mut self, word: &str) -> Result<(), ParseError> {
        let token = self.next();
        if token.text.eq_ignore_ascii_case(word) { Ok(()) } else { Err(expected(word, token)) }
    }
    pub(super) fn consume(&mut self, kind: TokenKind) -> bool {
        if self.peek().kind == kind { self.position += 1; true } else { false }
    }
    pub(super) fn expect(&mut self, kind: TokenKind) -> Result<SpannedToken<'a>, ParseError> {
        let token = self.next();
        if token.kind == kind { Ok(token) } else { Err(expected(&kind.to_string(), token)) }
    }
    pub(super) fn identifier(&mut self) -> Result<String, ParseError> { Self::ident_text(self.next()) }
    pub(super) fn ident_text(token: SpannedToken<'_>) -> Result<String, ParseError> {
        match token.kind {
            TokenKind::Ident => Ok(token.text.to_string()),
            TokenKind::DoubleQuotedIdent => Ok(Self::unquote(token.text, '"')),
            _ => Err(expected("identifier", token)),
        }
    }
    pub(super) fn string(&mut self) -> Result<String, ParseError> {
        let token = self.next();
        if token.kind == TokenKind::String {
            Ok(Self::unquote(token.text, char::from(39)))
        } else { Err(expected("string", token)) }
    }
    pub(super) fn unquote(value: &str, quote: char) -> String {
        value[1..value.len() - 1].replace(&format!("{quote}{quote}"), &quote.to_string())
    }
    fn peek(&self) -> SpannedToken<'a> { self.tokens.get(self.position).copied().unwrap_or_else(eof) }
    pub(super) fn next(&mut self) -> SpannedToken<'a> {
        let token = self.peek();
        if token.kind != TokenKind::EOF { self.position += 1; }
        token
    }
}

fn expected(expected: &str, token: SpannedToken<'_>) -> ParseError {
    ParseError::Expected { expected: expected.into(), found: token.kind.to_string(), span: token.span }
}
fn eof<'a>() -> SpannedToken<'a> {
    SpannedToken { kind: TokenKind::EOF, text: "", span: Span::default() }
}
