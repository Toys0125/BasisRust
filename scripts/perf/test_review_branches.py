"""The branch probe must compile the decoder from each measured revision."""

from pathlib import Path
import subprocess
import tempfile
import unittest

from harness.io import ROOT
from harness.review_branches import overlay_transport, property_probe, transport_sources


DECODER = """#[derive(Clone, Copy)]
#[repr(u8)]
pub enum PacketProperty { Unreliable }
impl PacketProperty {
    pub fn from_byte(_: u8) -> Option<Self> {
        Some(Self::Unreliable)
    }
}
"""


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
            (root / "lib.rs").write_text("#[derive(Debug)]\nstruct Before;\n" + DECODER + "mod after;\n")
            probe = property_probe(root)
            self.assertTrue(probe.startswith(DECODER))
            self.assertNotIn("mod after", probe)
            self.assertIn("PacketProperty::from_byte(x)", probe)

    def test_switching_layouts_replaces_or_removes_the_wire_module(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            crate = Path("transport/src")
            checkout = root / "repo"
            src = checkout / crate
            src.mkdir(parents=True)
            target = root / "build"
            (target / crate).mkdir(parents=True)
            git = ["git", "-C", str(checkout), "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                   "-c", "commit.gpgsign=false", "-c", "core.autocrlf=false",
                   "-c", f"core.hooksPath={root / 'no-hooks'}"]
            subprocess.run(git + ["init", "-q"], check=True)
            (src / "lib.rs").write_text(DECODER, encoding="utf-8")
            subprocess.run(git + ["add", "."], check=True)
            subprocess.run(git + ["commit", "-qm", "inline"], check=True)
            (src / "lib.rs").write_text("pub mod wire;\npub use wire::PacketProperty;\n")
            (src / "wire.rs").write_text(DECODER.replace("Unreliable", "Ping"))
            subprocess.run(git + ["add", "."], check=True)
            subprocess.run(git + ["commit", "-qm", "split"], check=True)

            # Build in both orders, reusing the same directory as the runner.
            for revision, name in (("HEAD", "Ping"), ("HEAD^", "Unreliable"), ("HEAD", "Ping")):
                overlay_transport(target / crate, transport_sources(git, revision, crate))
                self.assertEqual((target / crate / "wire.rs").exists(), revision == "HEAD")
                self.assertIn("Self::" + name, property_probe(target / crate))
                self.assertIn("mod bench_branches;", (target / crate / "lib.rs").read_text())

    def test_missing_decoder_is_reported_before_building(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / "lib.rs").write_text("pub use wire::PacketProperty;")
            with self.assertRaisesRegex(ValueError, "Missing PacketProperty"):
                property_probe(root)
            (root / "wire.rs").write_text("pub enum PacketProperty {}")
            with self.assertRaisesRegex(ValueError, "Incomplete PacketProperty"):
                property_probe(root)
