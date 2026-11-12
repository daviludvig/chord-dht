import unittest

from app.book import doc_id, paragraphs, terms

LONG_A = "The first long paragraph talks about curiosity, and it has to be longer than eighty characters."
LONG_B = "A second paragraph, in the next chapter, which is also comfortably longer than eighty characters."

SAMPLE = "\n".join([
    "Project Gutenberg header, dropped.",
    "*** START OF THE PROJECT GUTENBERG EBOOK SAMPLE ***",
    "",
    "Sample; a title page",
    "",
    " CONTENTS",
    "",
    " Letter 1",
    " Chapter 1",
    "",
    "Letter 1",
    "",
    "Too short to keep.",
    "",
    "The first long paragraph talks about curiosity,",  # LONG_A, wrapped over two lines
    "and it has to be longer than eighty characters.",
    "",
    "Chapter 1",
    "",
    LONG_B,
    "",
    "*** END OF THE PROJECT GUTENBERG EBOOK SAMPLE ***",
    "A footer paragraph that must not be indexed, even though it is longer than eighty characters.",
])


class ParagraphsTest(unittest.TestCase):
    def test_keeps_only_the_long_paragraphs_of_the_book(self):
        found = paragraphs(SAMPLE)
        self.assertEqual([(p["section"], p["paragraph"]) for p in found],
                         [("Letter 1", 1), ("Chapter 1", 1)])

    def test_joins_wrapped_lines_with_a_space(self):
        self.assertEqual(paragraphs(SAMPLE)[0]["text"], LONG_A)

    def test_skips_header_contents_and_footer(self):
        text = " ".join(p["text"] for p in paragraphs(SAMPLE))
        for dropped in ("header", "title page", "CONTENTS", "footer"):
            self.assertNotIn(dropped, text)

    def test_handles_windows_line_endings(self):
        self.assertEqual(paragraphs(SAMPLE.replace("\n", "\r\n")), paragraphs(SAMPLE))


class TermsTest(unittest.TestCase):
    def test_drops_accents_and_lowercases(self):
        self.assertEqual(terms("Café DÉJÀ"), {"cafe", "deja"})

    def test_splits_on_anything_but_letters_and_digits(self):
        self.assertEqual(terms("cabin-window, 1818!"), {"cabin", "window", "1818"})

    def test_drops_short_words_and_stop_words(self):
        self.assertEqual(terms("I am in the fire with my curiosity"), {"fire", "curiosity"})


class DocIdTest(unittest.TestCase):
    def test_is_twelve_hex_digits_and_stable(self):
        self.assertRegex(doc_id(LONG_A), r"^[0-9a-f]{12}$")
        self.assertEqual(doc_id(LONG_A), doc_id(LONG_A))
        self.assertNotEqual(doc_id(LONG_A), doc_id(LONG_B))


if __name__ == "__main__":
    unittest.main()
