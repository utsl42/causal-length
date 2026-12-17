use super::*;
use std::cmp::max;

#[cfg(feature = "serialization")]
use serde_derive::{Deserialize, Serialize};

/// Causal Length Register
///
/// Register implements a single member for the set described in the paper, with the addition of a
/// tag. Sort of acts like a CRDT Option type. Register doesn't directly use the tag, but it also
/// acts as a delta for the other CRDT's in this crate.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
#[cfg_attr(feature = "serialization", derive(Serialize, Deserialize))]
pub struct Register<T, Tag, CL>
where
    T: Key,
    Tag: TagT,
    CL: CausalLength,
{
    pub(crate) item: T,
    pub(crate) tag: Tag,
    pub(crate) length: CL,
}

impl<T, Tag, CL> Register<T, Tag, CL>
where
    T: Key,
    Tag: TagT,
    CL: CausalLength,
{
    /// Create a new `Register`
    pub fn new(item: T, tag: Tag) -> Register<T, Tag, CL> {
        Register {
            item,
            tag,
            length: CL::one(),
        }
    }

    pub(crate) fn make<I>(item: I, tag: Tag, length: CL) -> Register<T, Tag, CL>
    where
        I: Into<T>,
    {
        Register {
            item: item.into(),
            tag,
            length,
        }
    }

    /// Returns `None` if the register is empty. If present returns `Some(&T, Tag)`
    pub fn get(&self) -> Option<(&T, Tag)> {
        match &self {
            Register { item, tag, length } if length.is_odd() => Some((item, *tag)),
            _ => None,
        }
    }

    /// Set value
    pub fn set(&mut self, item: T, tag: Tag) {
        self.item = item;
        self.tag = max(self.tag, tag);

        if self.length.is_odd() {
            self.length = self.length + CL::one() + CL::one();
        } else {
            self.length = self.length + CL::one();
        }
    }

    /// Clear value
    pub fn clear(&mut self, tag: Tag) {
        if self.length.is_odd() {
            self.length = self.length + CL::one();
            self.tag = max(self.tag, tag);
        }
    }

    // Accessor for tag
    pub fn item(&self) -> &T {
        &self.item
    }

    // Accessor for tag
    pub fn tag(&self) -> Tag {
        self.tag
    }

    // Accessor for length
    pub fn length(&self) -> CL {
        self.length
    }
}

impl<T, Tag, CL> Register<T, Tag, CL>
where
    T: Key + Ord,
    Tag: TagT,
    CL: CausalLength,
{
    /// Merge two register values
    pub fn merge(&mut self, other: &Register<T, Tag, CL>) {
        // Longer wins regardless of parity. An even winner is a hidden
        // tombstone, so this only affects hidden state — but hidden tags
        // drive `retain`/`min_tag`, so they must be order-independent.
        if other.length > self.length {
            self.item = other.item.clone();
            self.tag = other.tag;
        }
        if other.length == self.length {
            if other.tag > self.tag {
                self.item = other.item.clone();
                self.tag = max(self.tag, other.tag);
            } else if other.tag == self.tag && other.item > self.item {
                self.item = other.item.clone();
            }
        }
        self.length = max(self.length, other.length);
    }
}

#[cfg(test)]
use quickcheck::{Arbitrary, Gen};
#[cfg(test)]
impl<T, Tag, CL> Arbitrary for Register<T, Tag, CL>
where
    T: Key + Arbitrary,
    Tag: TagT + Arbitrary,
    CL: CausalLength + Arbitrary,
{
    fn arbitrary(g: &mut Gen) -> Register<T, Tag, CL> {
        Register::make(T::arbitrary(g), Tag::arbitrary(g), CL::arbitrary(g))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use quickcheck_macros::quickcheck;

    #[test]
    fn test_merge() {
        let mut reg1: Register<&str, u32, u16> = Register::new("foo", 0);
        let mut reg2 = reg1.clone();
        let mut reg3 = reg1.clone();

        reg3.clear(2);
        reg2.set("bar", 2);

        reg1.merge(&reg2);
        reg1.merge(&reg3);

        assert_eq!(reg1, reg2);
        assert_eq!(reg1.length, 3);
        assert_eq!(reg1.get(), Some((&"bar", 2)));
    }

    #[cfg(feature = "serialization")]
    #[test]
    fn test_serialization() {
        let reg1: Register<&str, u32, u16> = Register::new("foo", 0);
        let data = serde_json::to_string(&reg1).unwrap();
        assert_eq!(&data, r#"{"item":"foo","tag":0,"length":1}"#);
    }

    fn merge(mut acc: Register<u8, u8, u8>, el: &Register<u8, u8, u8>) -> Register<u8, u8, u8> {
        acc.merge(el);
        acc
    }

    #[quickcheck]
    fn is_merge_commutative(xs: Vec<Register<u8, u8, u8>>) -> bool {
        let left = xs.iter().fold(Register::default(), merge);
        let right = xs.iter().rfold(Register::default(), merge);
        // full state, not just the visible projection: hidden (tombstone)
        // state drives `retain`/`min_tag` decisions and must be confluent
        left == right
    }

    #[test]
    fn test_fup() {
        let xs = vec![
            Register {
                item: 255,
                tag: 174,
                length: 1,
            },
            Register {
                item: 9,
                tag: 162,
                length: 176,
            },
        ];
        let left = xs.iter().fold(Register::default(), merge);
        let right = xs.iter().rfold(Register::default(), merge);
        assert_eq!(left.get(), right.get());
    }

    // Regression witnesses for merge-order invariants. Each witness is
    // synthetic: small round numbers whose *shape* is the point, stated in
    // the comment. The originals were shrunk quickcheck counterexamples
    // from the 2026-12 experiment where the length-win branch used
    // `max(self.tag, other.tag)` instead of the winner's tag; quickcheck's
    // shrunk input is preserved in each comment for provenance. If one of
    // these fails, the winner's-tag rule broke: a register must carry only
    // its own tag, so a shorter register's tag can never leak into the
    // result. Any pair with the stated shape exhibits the same property.

    #[test]
    fn test_max_tag_regression_shorter_higher_tag() {
        // Shape: a SHORT register whose tag is HIGHER than the long
        // register's tag. The long register wins on length and brings only
        // its own tag, in either merge order.
        // (quickcheck shrunk the original failure to
        //  [(47, tag 34, len 175), (141, tag 161, len 5)].)
        let shorter = Register { item: 1, tag: 9, length: 1 };
        let longer = Register { item: 2, tag: 3, length: 5 };
        let mut left = shorter.clone();
        left.merge(&longer);
        let mut right = longer.clone();
        right.merge(&shorter);
        assert_eq!(left, right);
    }

    #[test]
    fn test_even_max_length_confluence() {
        // Shape: a short ADD (odd length) and a long TOMBSTONE (even).
        // Before the parity condition was dropped from the length-win
        // branch, the tombstone overwrote only `length`, so whichever
        // register merged first had its item embedded in the result.
        // (quickcheck's minimal witness was
        //  [(0, tag 0, len 0), (1, tag 0, len 2)].)
        let short_add = Register { item: 9, tag: 0, length: 1 };
        let long_tombstone = Register { item: 3, tag: 0, length: 2 };
        let mut left = short_add.clone();
        left.merge(&long_tombstone);
        let mut right = long_tombstone.clone();
        right.merge(&short_add);
        assert_eq!(left, right);
    }

    // Exhaustive law checks over the smallest domain in which every
    // pairwise relation is inhabited: lengths 0..=5 cover equal / shorter /
    // longer crossed with odd / even (0 is the empty-register edge); tags
    // and items cover tie / higher / lower. These are deterministic and
    // complete over that domain; the quickcheck laws above search the full
    // u8 range randomly instead. The pre-fix parity condition violated
    // commutativity and associativity on every pair whose maximum length
    // was even.

    const DOMAIN_LENGTHS: std::ops::RangeInclusive<u8> = 0..=5;
    const DOMAIN_TAGS: std::ops::RangeInclusive<u8> = 0..=2;
    const DOMAIN_ITEMS: std::ops::RangeInclusive<u8> = 0..=1;

    fn law_domain() -> Vec<Register<u8, u8, u8>> {
        let mut v = Vec::new();
        for length in DOMAIN_LENGTHS.clone() {
            for tag in DOMAIN_TAGS.clone() {
                for item in DOMAIN_ITEMS.clone() {
                    v.push(Register { item, tag, length });
                }
            }
        }
        v
    }

    #[test]
    fn merge_is_commutative_exhaustive() {
        // a ⊕ b == b ⊕ a
        let d = law_domain();
        for a in &d {
            for b in &d {
                let mut ab = a.clone();
                ab.merge(b);
                let mut ba = b.clone();
                ba.merge(a);
                assert_eq!(ab, ba, "commutativity failed: a={:?} b={:?}", a, b);
            }
        }
    }

    #[test]
    fn merge_is_idempotent_exhaustive() {
        // a ⊕ a == a
        for a in law_domain() {
            let mut aa = a.clone();
            aa.merge(&a);
            assert_eq!(aa, a, "idempotence failed: a={:?}", a);
        }
    }

    #[test]
    fn merge_is_associative_exhaustive() {
        // (a ⊕ b) ⊕ c == a ⊕ (b ⊕ c)
        let d = law_domain();
        for a in &d {
            for b in &d {
                for c in &d {
                    let mut left = a.clone();
                    left.merge(b);
                    left.merge(c);
                    let mut bc = b.clone();
                    bc.merge(c);
                    let mut right = a.clone();
                    right.merge(&bc);
                    assert_eq!(
                        left, right,
                        "associativity failed: a={:?} b={:?} c={:?}",
                        a, b, c
                    );
                }
            }
        }
    }
}
