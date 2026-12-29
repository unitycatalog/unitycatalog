import pytest
import pytest_asyncio
import subprocess
import os
import time
import requests
import signal
import socket
import tempfile
from pathlib import Path

from unitycatalog.client import (
    ApiClient,
    CatalogsApi,
    Configuration,
    FunctionsApi,
    GrantsApi,
    ModelVersionsApi,
    RegisteredModelsApi,
    SchemasApi,
    TablesApi,
    TemporaryCredentialsApi,
    VolumesApi,
)
from unitycatalog.client.delta.api import DeltaTablesApi, DeltaTemporaryCredentialsApi


SERVER_PORT = 8080
STARTUP_POLL_SECONDS = 2


def port_is_taken(port):
    """True when something already listens on the local port."""
    with socket.socket() as probe:
        return probe.connect_ex(("localhost", port)) == 0


def snapshot_etc_conf():
    """Maps each file under the checkout's etc/conf to its size and mtime."""
    return {
        str(f): (f.stat().st_size, f.stat().st_mtime_ns)
        for f in sorted(Path("etc/conf").rglob("*"))
        if f.is_file()
    }


def free_port():
    """A port nothing listens on right now."""
    with socket.socket() as s:
        s.bind(("localhost", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="session")
def etc_conf_before_server():
    """The checkout's etc/conf as it was before the server started."""
    return snapshot_etc_conf()


@pytest.fixture(scope="session", autouse=True)
def uc_server(etc_conf_before_server):
    """Starts the server with its own configuration folder; yields that folder as a Path."""
    with tempfile.TemporaryDirectory(prefix="uc-conf-") as conf_dir:
        # The tests talk to this port, so another listener on it would be taken for our server.
        if port_is_taken(SERVER_PORT):
            raise Exception(f"Port {SERVER_PORT} is already in use by another process")
        # An exact-name entry wins over the prefixed variable, so drop the folder entry. The fixture
        # needs generated-key mode to write keys into conf_dir. The server reads a signing key file
        # setting from the environment before server.properties, and an empty exact-name entry wins
        # over both the prefixed variable and the file and counts as unset, so it forces that mode
        # whatever the developer's shell or etc/conf/server.properties names.
        inherited = {"server.configuration-folder", "UC_SERVER_TOKEN_SIGNING_PRIVATE_KEY_FILE"}
        env = {k: v for k, v in os.environ.items() if k not in inherited}
        env["server.token-signing-private-key-file"] = ""
        env["UC_SERVER_CONFIGURATION_FOLDER"] = conf_dir
        # Our JVM serves /readyz on this port in the same start() that binds SERVER_PORT, so a 200
        # there comes from our server and not from whatever else may answer on SERVER_PORT.
        obs_port = free_port()
        # The log lives in this launch's own folder, so a second launch cannot truncate it.
        log_file = str(Path(conf_dir) / "server_log.txt")
        process = None
        try:
            with open(log_file, 'w') as fp:
                process = subprocess.Popen(["bin/start-uc-server", "--obs-port", str(obs_port)],
                                           stdout=fp, stderr=fp,
                                           env=env, start_new_session=True)
            print(f">> Started server with PID {os.getpgid(process.pid)}")
            print(">> Waiting for server to accept connections ...")
            for _ in range(90):
                return_code = process.poll()
                if return_code is not None:
                    with open(log_file, 'r') as lf:
                        log = lf.read()
                    raise Exception(f"Server exited with code {return_code}. Log:\n{log}")
                try:
                    response = requests.get(f"http://localhost:{obs_port}/readyz", timeout=60)
                    if response.status_code == 200:
                        print("Server is running.")
                        break
                except requests.RequestException:
                    pass

                time.sleep(STARTUP_POLL_SECONDS)
            else:
                with open(log_file, 'r') as lf:
                    log = lf.read()
                print(f">> Server is taking too long to get ready, failing tests. Log:\n{log}")
                raise Exception(f"Server took too long to start. Log:\n{log}")
            yield Path(conf_dir)

        # Stop server, and wait for it before the folder is removed
        finally:
            if process is not None:
                try:
                    os.killpg(os.getpgid(process.pid), signal.SIGTERM)
                    process.wait(timeout=30)
                    print(">> Stopped the server")
                except ProcessLookupError:
                    # Process already terminated
                    pass
                except subprocess.TimeoutExpired:
                    os.killpg(os.getpgid(process.pid), signal.SIGKILL)
                    process.wait()


@pytest_asyncio.fixture()
async def api_client():
    """
    Asynchronous fixture to initialize and yield the ApiClient.
    """
    config = Configuration(host="http://localhost:8080/api/2.1/unity-catalog")
    client = ApiClient(config)
    yield client
    await client.close()


@pytest_asyncio.fixture()
async def catalogs_api(api_client):
    return CatalogsApi(api_client)


@pytest_asyncio.fixture()
async def functions_api(api_client):
    return FunctionsApi(api_client)


@pytest_asyncio.fixture()
async def grants_api(api_client):
    return GrantsApi(api_client)


@pytest_asyncio.fixture()
async def model_versions_api(api_client):
    return ModelVersionsApi(api_client)


@pytest_asyncio.fixture()
async def registered_models_api(api_client):
    return RegisteredModelsApi(api_client)


@pytest_asyncio.fixture()
async def schemas_api(api_client):
    return SchemasApi(api_client)


@pytest_asyncio.fixture()
async def tables_api(api_client):
    return TablesApi(api_client)


@pytest_asyncio.fixture()
async def temporary_credentials_api(api_client):
    return TemporaryCredentialsApi(api_client)


@pytest_asyncio.fixture()
async def volumes_api(api_client):
    return VolumesApi(api_client)


@pytest_asyncio.fixture()
async def delta_tables_api(api_client):
    return DeltaTablesApi(api_client)


@pytest_asyncio.fixture()
async def delta_temporary_credentials_api(api_client):
    return DeltaTemporaryCredentialsApi(api_client)
