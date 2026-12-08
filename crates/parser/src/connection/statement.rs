use super::{ConnectionOptionValue, ConnectionStatement};
use super::cursor::Cursor;
use crate::parser::ParseError;
use crate::token::{SpannedToken, TokenKind};

pub(crate) fn parse_tokens(tokens: Vec<SpannedToken<'_>>) -> Result<ConnectionStatement, ParseError> {
    let mut parser = Cursor::new(tokens);
    let statement = parser.parse()?;
    parser.finish()?;
    Ok(statement)
}

impl Cursor<'_> {
    fn parse(&mut self) -> Result<ConnectionStatement, ParseError> {
        if self.consume_word("create") {
            let replace = if self.consume_word("or") { self.expect_word("replace")?; true } else { false };
            self.expect_word("connection")?;
            let name = self.identifier()?;
            self.expect_word("to")?;
            let uri = self.string()?;
            let options = self.create_options()?;
            Ok(ConnectionStatement::Create { name, uri, options, replace })
        } else if self.consume_word("show") {
            self.expect_word("connections")?;
            Ok(ConnectionStatement::Show)
        } else if self.consume_word("drop") {
            self.expect_word("connection")?;
            Ok(ConnectionStatement::Drop { name: self.identifier()? })
        } else {
            self.expect_word("describe")?;
            self.expect(TokenKind::At)?;
            let name = self.identifier()?;
            self.expect(TokenKind::LParen)?;
            let path = self.string()?;
            self.expect(TokenKind::RParen)?;
            let options = self.literal_options()?;
            Ok(ConnectionStatement::Describe { name, path, options })
        }
    }

    fn create_options(&mut self) -> Result<Vec<(String, ConnectionOptionValue)>, ParseError> {
        if !self.consume_word("with") { return Ok(Vec::new()); }
        self.expect(TokenKind::LParen)?;
        let mut options: Vec<(String, ConnectionOptionValue)> = Vec::new();
        loop {
            let key_token = self.next();
            let key = Self::ident_text(key_token)?;
            self.expect(TokenKind::Eq)?;
            let value = self.option_value(true)?;
            if options.iter().any(|(existing, _)| existing.eq_ignore_ascii_case(&key)) {
                return Err(ParseError::Unexpected {
                    token: format!("duplicate option {key}"), span: key_token.span,
                });
            }
            options.push((key, value));
            if !self.consume(TokenKind::Comma) { break; }
        }
        self.expect(TokenKind::RParen)?;
        Ok(options)
    }

    fn literal_options(&mut self) -> Result<Vec<(String, String)>, ParseError> {
        if !self.consume_word("with") { return Ok(Vec::new()); }
        self.expect(TokenKind::LParen)?;
        let mut options: Vec<(String, String)> = Vec::new();
        loop {
            let key_token = self.next();
            let key = Self::ident_text(key_token)?;
            self.expect(TokenKind::Eq)?;
            let value = match self.option_value(false)? {
                ConnectionOptionValue::Literal(value) => value,
                ConnectionOptionValue::Secret(_) => unreachable!("secrets are disallowed here"),
            };
            if options.iter().any(|(existing, _)| existing.eq_ignore_ascii_case(&key)) {
                return Err(ParseError::Unexpected {
                    token: format!("duplicate option {key}"), span: key_token.span,
                });
            }
            options.push((key, value));
            if !self.consume(TokenKind::Comma) { break; }
        }
        self.expect(TokenKind::RParen)?;
        Ok(options)
    }

    fn option_value(&mut self, allow_secret: bool) -> Result<ConnectionOptionValue, ParseError> {
        let token = self.next();
        let literal = match token.kind {
            TokenKind::String => Some(Cursor::unquote(token.text, char::from(39))),
            TokenKind::Number => Some(token.text.to_string()),
            TokenKind::Plus | TokenKind::Minus => {
                let number = self.next();
                if number.kind == TokenKind::Number {
                    Some(format!("{}{}", token.text, number.text))
                } else {
                    return Err(ParseError::Unexpected {
                        token: number.kind.to_string(), span: number.span,
                    });
                }
            }
            TokenKind::True => Some("true".into()),
            TokenKind::False => Some("false".into()),
            TokenKind::Ident if allow_secret && token.text.eq_ignore_ascii_case("secret") => {
                self.expect(TokenKind::LParen)?;
                let name = self.string()?;
                self.expect(TokenKind::RParen)?;
                return Ok(ConnectionOptionValue::Secret(name));
            }
            _ => None,
        };
        literal.map(ConnectionOptionValue::Literal).ok_or_else(|| ParseError::Unexpected {
            token: token.kind.to_string(), span: token.span,
        })
    }
}
