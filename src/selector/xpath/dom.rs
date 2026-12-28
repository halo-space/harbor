use std::collections::HashMap;
use std::ops::Range;

use parsec_xpath::{Attr, NodeType, TagKey, Tree};
use scrape_core::{Document, Node, NodeId, NodeKind};

use crate::selector::Error;

// XPath node 0 is a logical document above the HTML root. Other IDs are
// one-based positions in document order. The actual nodes and strings stay in Soup.
pub(super) struct Dom<'a> {
    doc: &'a Document,
    ids: HashMap<NodeId, u32>,
    nodes: Vec<(NodeId, Range<u32>)>,
    attrs: Vec<(&'a str, &'a str)>,
}

impl<'a> Dom<'a> {
    pub(super) fn new(doc: &'a Document) -> Result<Self, Error> {
        let mut ids = HashMap::with_capacity(doc.len());
        let mut nodes = Vec::with_capacity(doc.len());
        let mut attrs = Vec::new();
        let offset = |n| u32::try_from(n).map_err(|_| Error::XPath("document too large".into()));
        if let Some(root) = doc.root() {
            for id in std::iter::once(root).chain(doc.descendants(root)) {
                let start = offset(attrs.len())?;
                if let Some(map) = doc.get(id).and_then(|node| node.kind.attributes()) {
                    attrs.extend(
                        map.iter()
                            .map(|(key, value)| (key.as_str(), value.as_str())),
                    );
                }
                nodes.push((id, start..offset(attrs.len())?));
                ids.insert(id, offset(nodes.len())?);
            }
        }
        Ok(Self {
            doc,
            ids,
            nodes,
            attrs,
        })
    }

    fn node(&self, n: u32) -> Option<&Node> {
        let (id, _) = self.nodes.get(n.checked_sub(1)? as usize)?;
        self.doc.get(*id)
    }

    fn get(&self, n: u32, key: &str) -> Option<&str> {
        self.node(n)?
            .kind
            .attributes()?
            .get(key)
            .map(String::as_str)
    }

    pub(super) fn text(&self, n: u32) -> String {
        if matches!(self.kind(n), NodeType::Text | NodeType::Comment) {
            return self.data(n).to_owned();
        }
        let Some(root) = self.doc.root() else {
            return String::new();
        };
        let id = if n == 0 {
            root
        } else {
            self.nodes[n as usize - 1].0
        };
        let mut text = String::new();
        for child in self.doc.descendants(id) {
            if let Some(NodeKind::Text { content }) = self.doc.get(child).map(|node| &node.kind) {
                text.push_str(content);
            }
        }
        text
    }
}

impl Tree for Dom<'_> {
    fn len(&self) -> usize {
        self.nodes.len() + 1
    }

    fn kind(&self, n: u32) -> NodeType {
        match self.node(n).map(|node| &node.kind) {
            None => NodeType::Document,
            Some(NodeKind::Element { .. }) => NodeType::Element,
            Some(NodeKind::Text { .. }) => NodeType::Text,
            Some(NodeKind::Comment { .. }) => NodeType::Comment,
        }
    }

    fn parent(&self, n: u32) -> Option<u32> {
        let node = self.node(n)?;
        Some(
            node.parent
                .and_then(|id| self.ids.get(&id).copied())
                .unwrap_or(0),
        )
    }

    fn first_child(&self, n: u32) -> Option<u32> {
        if n == 0 {
            return (!self.nodes.is_empty()).then_some(1);
        }
        self.ids.get(&self.node(n)?.first_child?).copied()
    }

    fn prev_sibling(&self, n: u32) -> Option<u32> {
        self.ids.get(&self.node(n)?.prev_sibling?).copied()
    }

    fn next_sibling(&self, n: u32) -> Option<u32> {
        self.ids.get(&self.node(n)?.next_sibling?).copied()
    }

    fn local_name(&self, n: u32) -> &str {
        self.node(n)
            .and_then(|node| node.kind.tag_name())
            .unwrap_or("")
    }

    fn qualified_name(&self, n: u32) -> &str {
        self.local_name(n)
    }

    fn namespace_uri(&self, _: u32) -> &str {
        ""
    }

    fn tag_key(&self, n: u32) -> TagKey<'_> {
        TagKey::Name(self.local_name(n))
    }

    fn attribute_count(&self, n: u32) -> u32 {
        if n == 0 {
            return 0;
        }
        let range = &self.nodes[n as usize - 1].1;
        range.end - range.start
    }

    fn attribute(&self, n: u32, i: u32) -> Option<Attr<'_>> {
        if i >= self.attribute_count(n) {
            return None;
        }
        let start = self.nodes[n as usize - 1].1.start;
        let (name, value) = self.attrs[(start + i) as usize];
        Some(Attr {
            qualified_name: name,
            local_name: name,
            namespace_uri: "",
            value,
        })
    }

    fn data(&self, n: u32) -> &str {
        match self.node(n).map(|node| &node.kind) {
            Some(NodeKind::Text { content } | NodeKind::Comment { content }) => content,
            _ => "",
        }
    }

    fn pi_target(&self, _: u32) -> Option<&str> {
        None
    }

    fn is_xml(&self) -> bool {
        false
    }

    fn id(&self, n: u32) -> Option<&str> {
        self.get(n, "id")
    }

    fn lang(&self, n: u32) -> Option<&str> {
        self.get(n, "lang")
    }
}
