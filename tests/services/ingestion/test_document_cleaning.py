"""Unit tests for the shared, format-aware document cleaning pass."""
from unittest.mock import patch

from services.ingestion.src import document_cleaning as dc


class TestStripLineNumberGutters:
    def test_strips_sequential_gutter_with_reset(self):
        text = "\n".join(f"{i} content line {i}" for i in range(1, 9))
        out = dc.strip_line_number_gutters(text)
        assert "content line 1" in out
        assert not any(line.strip().startswith(("1 ", "2 ")) for line in out.split("\n"))

    def test_keeps_markdown_prefix_when_stripping(self):
        text = "\n".join(["## 1 Heading text"] + [f"{i} body {i}" for i in range(2, 7)])
        out = dc.strip_line_number_gutters(text)
        assert out.split("\n")[0] == "## Heading text"

    def test_does_not_strip_non_gutter_numbers(self):
        # A couple of coincidental leading numbers must not be treated as a gutter.
        text = "5 U.S.C. 552 applies here.\nThis is ordinary prose.\nAnother line."
        assert dc.strip_line_number_gutters(text) == text

    def test_drops_bare_wrapped_gutter_number(self):
        text = "1 first\n2\n3 third\n4 fourth\n5 fifth\n6 sixth"
        out = dc.strip_line_number_gutters(text)
        assert "\n2\n" not in "\n" + out + "\n"


class TestRemoveRepeatedFurniture:
    def test_removes_repeated_short_header(self):
        header = "34-LS0258 Draft"
        text = "\n".join([header, "real content one", header, "real content two", header, "x"])
        out = dc.remove_repeated_furniture(text, min_repeats=3)
        assert header not in out
        assert "real content one" in out and "real content two" in out

    def test_preserves_distinct_appropriation_line_items(self):
        # Digit-varying line items must not collapse into "boilerplate".
        text = "\n".join(
            [
                "- $153,663,700 from General Fund; and",
                "- $6,750,000 from General Fund; and",
                "- $4,500,000 from General Fund; and",
            ]
        )
        assert dc.remove_repeated_furniture(text) == text

    def test_protects_subsection_markers(self):
        text = "\n".join(["(a)", "text a", "(b)", "text b", "(a)", "text c", "(a)"])
        out = dc.remove_repeated_furniture(text, min_repeats=2)
        assert "(a)" in out


class TestStripPageMarkers:
    def test_removes_dash_wrapped_footer_on_short_line(self):
        text = "body text here\n**HB0110E** **-1-** **SCS CSHB 110**\nmore body"
        out = dc.strip_page_markers(text)
        assert "HB0110E" not in out
        assert "body text here" in out and "more body" in out

    def test_removes_page_of_footer_even_varying(self):
        text = "alpha\nPage 5 of 12\nbeta\nPage 6 of 12\ngamma\nPage of 12"
        out = dc.strip_page_markers(text)
        assert "Page" not in out
        assert "alpha" in out and "beta" in out and "gamma" in out

    def test_removes_bare_page_numbers(self):
        assert dc.strip_page_markers("real\n2\n- 3 -\nmore") == "real\nmore"

    def test_preserves_statutory_citation_in_long_line(self):
        line = (
            "SECTION 3. In Colorado Revised Statutes, add 26-1-119.5 as follows, "
            "concerning the consolidated administration of public assistance programs."
        )
        assert dc.strip_page_markers(line) == line


class TestStripInlineGutters:
    def test_removes_sequential_inline_numbers(self):
        # A running counter 1..12 embedded mid-line (needs >= 10 tokens to trigger).
        words = ["alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta",
                 "theta", "iota", "kappa", "lambda", "mu", "nu"]
        text = " ".join(f"{w} {i}" for i, w in enumerate(words, 1)) + " end"
        out = dc.strip_inline_gutters(text)
        assert " 1 " not in out and " 7 " not in out and " 12 " not in out
        assert "alpha" in out and "mu" in out

    def test_survives_content_interleaved_with_gutter(self):
        # Statute-ish content numbers interleaved with the running counter 1..12.
        parts = []
        for i in range(1, 13):
            parts.append(f"provision {i} concerning section 4 of the code")
        out = dc.strip_inline_gutters(" ".join(parts))
        # The counter values are removed; the repeated content "4" is kept.
        assert "provision" in out and "section" in out

    def test_ignores_non_sequential_prose_numbers(self):
        # District ordinals / years are not sequential -> must be kept.
        text = "Representatives Scott of the 76 district, Bell of the 63 district, Davis of the 87 area"
        assert dc.strip_inline_gutters(text) == text

    def test_too_few_tokens_no_change(self):
        assert dc.strip_inline_gutters("a 1 b 2 c") == "a 1 b 2 c"


class TestRejoinSplitOrdinals:
    def test_rejoins_ordinals(self):
        assert dc.rejoin_split_ordinals("Scott of the 76 [th], Bell of the 63 [rd]") == (
            "Scott of the 76th, Bell of the 63rd"
        )


class TestStateCleaners:
    def test_florida_removes_header_and_doccode(self):
        text = "CS/HB 693 2026\nA real provision of the bill.\nhb693-01-c1"
        out = dc.clean_document(text, mime_id=2, state="FL")
        assert "CS/HB 693 2026" not in out and "hb693-01-c1" not in out
        assert "A real provision of the bill." in out

    def test_state_cleaner_only_applies_to_that_state(self):
        text = "CS/HB 693 2026\nA real provision of the bill."
        # A different state must not run FL's cleaner.
        assert "CS/HB 693 2026" in dc.clean_document(text, mime_id=2, state="GA")

    def test_unknown_state_is_safe(self):
        text = "SECTION 1. A provision."
        assert "A provision." in dc.clean_document(text, mime_id=2, state="ZZ")


class TestCleanDocument:
    def test_html_only_dehyphenates(self):
        text = "inter-\nstate commerce\n1 not a gutter here"
        # mime 1 (HTML) must not strip gutters/furniture, only dehyphenate.
        assert dc.clean_document(text, mime_id=1) == "interstate commerce\n1 not a gutter here"

    def test_pdf_strips_gutter(self):
        text = "\n".join([f"{i} line {i}" for i in range(1, 9)])
        out = dc.clean_document(text, mime_id=2)
        assert "1 line 1" not in out and "line 1" in out

    def test_guard_reverts_catastrophic_removal(self):
        # A pathological input where furniture removal would nuke most content is
        # reverted by the safety guard rather than destroying the text.
        line = "SECTION x. add 26-1-119.5 concerning things " * 3
        big = "\n".join(line for _ in range(20))
        out = dc.clean_document(big, mime_id=2)
        assert dc._nonspace_len(out) >= dc._nonspace_len(big) * (1 - dc._MAX_SAFE_REMOVAL)

    def test_empty_passthrough(self):
        assert dc.clean_document("", mime_id=2) == ""

    def test_guard_checks_cumulative_loss_against_true_original(self):
        """Each guarded step must be measured against the pristine input, not
        the previous step's output, or compounding loss across steps can
        exceed the advertised 40% ceiling while every individual call passes.
        """
        raw = "x" * 100
        step1_result = "x" * 66  # 34% lost vs raw -> an individual pass
        step2_result = "x" * 44  # 56% lost vs raw, but only 33% lost vs step1_result

        # Fixed behavior: both steps guarded against the same pristine `raw`.
        after_step1 = dc._guard(raw, step1_result)
        after_step2 = dc._guard(raw, step2_result)
        assert after_step1 == step1_result  # 34% loss is within the ceiling
        assert after_step2 == raw  # 56% cumulative loss is rejected

        # The bug this replaces: guarding sequentially against the previous
        # step's output instead of the original would have let this through,
        # since 33% < 40% looks safe in isolation.
        buggy_after_step2 = dc._guard(step1_result, step2_result)
        assert buggy_after_step2 == step2_result

    @patch.object(dc, "strip_line_number_gutters")
    @patch.object(dc, "strip_inline_gutters")
    @patch.object(dc, "strip_page_markers")
    @patch.object(dc, "remove_repeated_furniture")
    def test_clean_document_guards_every_step_against_the_original(
        self, mock_furniture, mock_markers, mock_inline, mock_leading
    ):
        """clean_document must thread the pristine input into every _guard
        call, not the running, already-cleaned value."""
        raw = "x" * 100
        mock_leading.return_value = "x" * 66  # -34% vs raw, passes alone
        mock_inline.return_value = "x" * 44  # -56% vs raw cumulatively
        mock_markers.side_effect = lambda t: t  # unguarded pass-through
        mock_furniture.side_effect = lambda t: t

        out = dc.clean_document(raw, mime_id=2)

        # If guarded against raw (fixed): the second step's cumulative loss
        # is rejected and the pipeline falls back to `raw` before furniture
        # removal/dehyphenation run on it.
        assert out == raw
