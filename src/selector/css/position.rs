use scrape_core::{
    CompiledSelector, Soup, Tag,
    query::{ScrapeSelector, matches_selector},
};
use selectors::{
    parser::{Component, RelativeSelector},
    visitor::SelectorVisitor,
};

struct Position;

impl SelectorVisitor for Position {
    type Impl = ScrapeSelector;

    fn visit_simple_selector(&mut self, part: &Component<Self::Impl>) -> bool {
        // Stop traversal as soon as a positional selector is found.
        !matches!(part, Component::Nth(_) | Component::NthOf(_))
    }

    fn visit_relative_selector_list(&mut self, list: &[RelativeSelector<Self::Impl>]) -> bool {
        list.iter().all(|s| s.selector.visit(self))
    }
}

pub(super) fn select<'a>(soup: &'a Soup, compiled: &CompiledSelector) -> Vec<Tag<'a>> {
    let selectors = compiled.selector_list();
    if selectors.slice().iter().all(|s| s.visit(&mut Position)) {
        return soup.select_compiled(compiled);
    }

    // scrape-core 0.2.9 keys its shared nth cache by a temporary wrapper address.
    // Keep the same DOM and compiled selector, but isolate each candidate's cache.
    let Some(root) = soup.root() else {
        return Vec::new();
    };
    let descendants = root.descendants();
    std::iter::once(root)
        .chain(descendants)
        .filter(|tag| matches_selector(soup.document(), tag.node_id(), selectors))
        .collect()
}
