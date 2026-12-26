"""The branch probe must compile the decoder from each measured revision."""

from pathlib import Path
import tempfile
import unittest

from harness.io import ROOT
from harness.review_branches import property_probe


class PropertyProbeTests(unittest.TestCase):
    def test_modular_transport_uses_the_actual_wire_decoder(self):
        probe = property_probe(ROOT / "BasisRustServer/crates/basis-transport/src")
        self.assertIn("pub enum PacketProperty {", probe)
        self.assertIn("impl PacketProperty {", probe)
        self.assertIn("fn from_byte(", probe)
        self.assertNotIn("pub enum DeliveryMethod", probe)
        self.assertNotIn("pub use wire", probe)

    def test_historical_transport_extracts_only_the_original_enum_and_impl(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            original = """#[derive(Clone, Copy)]
#[repr(u8)]
pub enum PacketProperty { Unreliable }
impl PacketProperty {
    pub fn from_byte(_: u8) -> Option<Self> {
        Some(Self::Unreliable)
    }
}
"""
            (root / "lib.rs").write_text("#[derive(Debug)]\nstruct Before;\n" + original + "mod after;\n")
            probe = property_probe(root)
            self.assertTrue(probe.startswith(original))
            self.assertNotIn("mod after", probe)
            self.assertIn("PacketProperty::from_byte(x)", probe)

    def test_missing_decoder_is_reported_before_building(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / "lib.rs").write_text("pub use wire::PacketProperty;")
            with self.assertRaisesRegex(ValueError, "Missing PacketProperty"):
                property_probe(root)
            (root / "wire.rs").write_text("pub enum PacketProperty {}")
            with self.assertRaisesRegex(ValueError, "Incomplete PacketProperty"):
                property_probe(root)
