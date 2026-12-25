import unittest
from media_reconciliation import gallery_plan, media_filename, gallery_ready


class MediaReconciliationTests(unittest.TestCase):
    def test_long_origin_name_is_shortened(self):
        name = media_filename("aswan-west-bank", "https://example.org/uploads/" + "x" * 240 + ".jpg")
        self.assertLess(len(name), 100)
        self.assertTrue(name.endswith(".jpg"))

    def test_duplicate_origin_downloaded_once(self):
        url = "https://example.org/uploads/photo.jpg"
        plan = gallery_plan({"aswan": [url, url], "cairo": [url]})
        self.assertEqual(plan["unique_downloads"], 1)
        self.assertEqual(plan["total_references"], 3)

    def test_existing_origin_not_redownloaded(self):
        url = "https://example.org/uploads/photo.webp"
        plan = gallery_plan({"aswan": [url]}, {url: "https://destination.example/uploads/photo.webp"})
        self.assertEqual(plan["unique_downloads"], 0)

    def test_no_source_ids_or_partial_publish(self):
        plan = gallery_plan({"aswan": ["https://example.org/a.jpg"]})
        self.assertFalse(gallery_ready(plan["galleries"]["aswan"], {}))
        key = plan["galleries"]["aswan"][0]["origin_sha256"]
        self.assertTrue(gallery_ready(plan["galleries"]["aswan"], {key: "https://destination.example/a.jpg"}))

    def test_reject_unsupported_media(self):
        with self.assertRaises(ValueError):
            gallery_plan({"aswan": ["https://example.org/a.php"]})


if __name__ == "__main__":
    unittest.main()
