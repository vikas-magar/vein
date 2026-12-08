use crate::parser::ParseError;
use crate::token::{Lexer, TokenKind};

/// Splits SQL at semicolons outside nested delimiters, strings, and comments.
pub fn split_statements(input: &str) -> Result<Vec<&str>, ParseError> {
    let mut statements = Vec::new();
    let mut delimiters = Vec::new();
    let mut start = 0;
    let mut has_tokens = false;
    for token in Lexer::new(input) {
        let token = token.map_err(ParseError::from)?;
        match token.kind {
            TokenKind::LParen => delimiters.push((TokenKind::RParen, token.span)),
            TokenKind::LBracket => delimiters.push((TokenKind::RBracket, token.span)),
            TokenKind::LBrace => delimiters.push((TokenKind::RBrace, token.span)),
            TokenKind::RParen | TokenKind::RBracket | TokenKind::RBrace => {
                if delimiters.pop().map(|(expected, _)| expected) != Some(token.kind) {
                    return Err(ParseError::Unexpected {
                        token: token.kind.to_string(),
                        span: token.span,
                    });
                }
            }
            TokenKind::Semicolon if delimiters.is_empty() => {
                if has_tokens {
                    statements.push(&input[start..token.span.start]);
                }
                start = token.span.end;
                has_tokens = false;
                continue;
            }
            _ => {}
        }
        has_tokens = true;
    }
    if let Some((expected, span)) = delimiters.last() {
        return Err(ParseError::Expected {
            expected: expected.to_string(),
            found: "EOF".into(),
            span: *span,
        });
    }
    if has_tokens {
        statements.push(&input[start..]);
    }
    Ok(statements)
}
