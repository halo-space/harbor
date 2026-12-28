//! XPath over the same HTML tree used by CSS.
mod dom;

use parsec_xpath::{Doc, Index, Item, NoExtensions, Value as Output, XPath};
use serde_json::{Number, Value};

use super::Error;
use dom::Dom;

pub(crate) fn compile(expr: &str) -> Result<XPath, Error> {
    XPath::new(expr).map_err(|error| Error::XPath(error.to_string()))
}

/// Borrows a parsed page and builds one index for all XPath queries on it.
pub struct Document<'a> {
    tree: Dom<'a>,
    index: Index,
}

impl<'a> Document<'a> {
    pub fn new(soup: &'a scrape_core::Soup) -> Result<Self, Error> {
        let tree = Dom::new(soup.document())?;
        let index = Index::build(&tree, &[0]);
        Ok(Self { tree, index })
    }

    /// Node sets yield their XPath string values in document order.
    /// Scalar expressions yield one string, finite number or boolean.
    pub fn select(&self, expr: &str) -> Result<Vec<Value>, Error> {
        let doc = Doc::new(&self.tree, &self.index);
        let output = compile(expr)?
            .evaluate(doc, 0, &[], &[], &NoExtensions)
            .map_err(|error| Error::XPath(error.to_string()))?;
        Ok(match output {
            Output::Nodes(items) => items
                .into_iter()
                .map(|item| match item {
                    Item::Node(n) => Value::String(self.tree.text(n)),
                    Item::Attr { owner, index } => Value::from(doc.attr_at(owner, index).1),
                    Item::Ns { decl, .. } => Value::from(doc.namespace_at(decl).1),
                })
                .collect(),
            Output::Str(s) => vec![Value::String(s.into_owned())],
            Output::Bool(b) => vec![Value::Bool(b)],
            // Keep integer counts usable by integer Item fields and URL templates.
            Output::Num(n) if n.fract() == 0.0 && n.abs() <= 9_007_199_254_740_991.0 => {
                vec![Value::from(n as i64)]
            }
            Output::Num(n) => {
                let number = Number::from_f64(n)
                    .ok_or_else(|| Error::XPath(format!("{expr}: non-finite number")))?;
                vec![Value::Number(number)]
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn queries_borrow_the_same_dom_and_index() {
        fn send_sync<T: Send + Sync>() {}
        send_sync::<Document<'_>>();
        let soup = scrape_core::Soup::parse_with_config(
            "<main><p id='a'>one <b>two</b><!--hidden--> three</p><p></p><p>last</p></main>",
            scrape_core::SoupConfig::builder()
                .include_comments(true)
                .build(),
        );
        let doc = Document::new(&soup).unwrap();
        assert_eq!(doc.select("//p").unwrap(), ["one two three", "", "last"]);
        assert_eq!(
            doc.select("//p/text()").unwrap(),
            ["one ", " three", "last"]
        );
        assert_eq!(doc.select("//p/@id").unwrap(), ["a"]);
        assert_eq!(doc.select("id('a')/b/../@id").unwrap(), ["a"]);
        assert_eq!(
            doc.select("/html/body/main/p[2]/following-sibling::p[1]")
                .unwrap(),
            ["last"]
        );
        assert_eq!(doc.select("//p/comment()").unwrap(), ["hidden"]);
        assert_eq!(
            doc.select("normalize-space(//p[1])").unwrap(),
            ["one two three"]
        );
        assert!(doc.select("//missing").unwrap().is_empty());
        assert_eq!(doc.select("count(//p)").unwrap(), [json!(3)]);
        assert_eq!(doc.select("1 div 2").unwrap(), [json!(0.5)]);
        assert_eq!(doc.select("boolean(//missing)").unwrap(), [json!(false)]);
        assert!(doc.select("0 div 0").is_err());
        assert!(doc.select("//[").is_err());
    }
}
