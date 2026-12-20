"""Offline tests for release ordering, retries and the public alpha aliases."""
import unittest
from unittest.mock import call, patch

import publish_npm as npm

VERSION = "0.1.0-alpha.10"
OLDER = "0.1.0-alpha.9"
PACKAGES = dict.fromkeys(["openwatch", npm.NAME, *(f"{npm.NAME}-{s}-{a}" for s, a in npm.PLATFORMS)],
                         ("package.tgz", "integrity"))


class PublishTest(unittest.TestCase):
    @patch("publish_npm.dist_tags")
    @patch("publish_npm.subprocess.run")
    @patch("publish_npm.published", return_value=True)
    def test_retry_after_all_uploads(self, published, run, tags):
        tags.side_effect = [{"latest": VERSION, "alpha": OLDER}, {"alpha": VERSION},
                            {"latest": VERSION}, {"alpha": VERSION}]
        npm.publish(PACKAGES, VERSION, False)
        self.assertEqual(published.call_count, 8)
        self.assertEqual([c.args[0] for c in published.call_args_list[-2:]], [npm.NAME, "openwatch"])
        self.assertEqual(run.call_args_list, [
            call(["npm", "dist-tag", "add", f"{name}@{VERSION}", "alpha"], check=True)
            for name in ("openwatch", npm.NAME)
        ])

    @patch("publish_npm.release")
    @patch("publish_npm.sync_alpha")
    def test_no_writes_on_other_channels_or_dry_run(self, sync, release):
        for version in ("0.1.0", "0.1.0-rc.1", "0.1.0-beta.1"):
            npm.publish(PACKAGES, version, False)
        npm.publish(PACKAGES, VERSION, True)
        sync.assert_not_called()

    @patch("publish_npm.subprocess.run")
    @patch("publish_npm.dist_tags")
    def test_idempotent_and_no_downgrade(self, tags, run):
        for state in ({"alpha": OLDER}, {"latest": VERSION}, {"latest": OLDER, "alpha": VERSION},
                      {"latest": "0.1.0"}):
            tags.return_value = state
            npm.sync_alpha(npm.NAME, OLDER)
        run.assert_not_called()

    @patch("publish_npm.sync_alpha")
    @patch("publish_npm.release", side_effect=[None, ValueError("integrity mismatch")])
    def test_no_tags_on_failed_loader(self, release, sync):
        with self.assertRaises(ValueError):
            npm.publish(PACKAGES, VERSION, False)
        sync.assert_not_called()
        self.assertEqual(release.call_count, 2)
        self.assertEqual(set(release.call_args.args[0]), {npm.NAME})

    @patch("publish_npm.time.sleep")
    @patch("publish_npm.subprocess.run")
    @patch("publish_npm.dist_tags", side_effect=[TimeoutError(), {"latest": OLDER},
                                                {"latest": VERSION}, {"latest": VERSION},
                                                {"alpha": VERSION}])
    def test_wait_for_registry_before_and_after_update(self, tags, run, sleep):
        npm.sync_alpha("openwatch", VERSION)
        run.assert_called_once()
        self.assertEqual(sleep.call_count, 3)


if __name__ == "__main__":
    unittest.main()
