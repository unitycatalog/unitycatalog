import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path


class MarkdownReferenceAuthTest(unittest.TestCase):
    def test_deployment_authentication_and_operation_schemes(self):
        root = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory)
            response = {"200": {"description": "OK"}}
            spec = {
                "openapi": "3.0.3",
                "info": {"title": "Test", "version": "1"},
                "paths": {
                    "/default": {"get": {"operationId": "inherited", "responses": response}},
                    "/secured": {
                        "get": {
                            "operationId": "secured",
                            "responses": response,
                            "security": [{"Bearer": []}, {"Cookie": []}],
                        }
                    },
                },
                "components": {
                    "securitySchemes": {
                        "Bearer": {"type": "http", "scheme": "bearer"},
                        "Cookie": {"type": "apiKey", "in": "cookie", "name": "Session"},
                    }
                },
            }
            (target / "input.json").write_text(json.dumps(spec))
            generate_fixture = (
                'eval { val dir = file(sys.env("UC_REFERENCE_TEST_DIR")); '
                'OpenApiHelper.generate((dir / "out").toString, Seq(OpenApiSpec('
                '(dir / "input.json").toString, templateDir = "build/templates/markdown", '
                'additionalProperties = Map("authenticationDescription" -> "Test policy"))), '
                '"markdown") }'
            )
            subprocess.run(
                ["build/sbt", "apiDocs/generate", generate_fixture], cwd=root,
                env=dict(os.environ, UC_REFERENCE_TEST_DIR=directory), check=True,
            )
            reference = target / "out"
            index = (reference / "README.md").read_text()
            inherited, secured = (reference / "Apis/DefaultApi.md").read_text().split(
                '<a name="secured">'
            )
            self.assertIn("Test policy", index)
            self.assertIn("- **Location**: Cookie", index)
            self.assertIn(
                "[authentication requirements](../README.md#documentation-for-authorization)",
                inherited,
            )
            self.assertIn("[Bearer](../README.md#Bearer)", secured)
            self.assertIn("[Cookie](../README.md#Cookie)", secured)

        self.assertIn("`UC_TOKEN` session cookie", (root / "api/README.md").read_text())
        self.assertIn(
            "`Authorization: Bearer <token>`", (root / "api/delta-docs/README.md").read_text()
        )


if __name__ == "__main__":
    unittest.main()
