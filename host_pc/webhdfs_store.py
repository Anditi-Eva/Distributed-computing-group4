"""Small WebHDFS client for immutable, versioned telecom file objects."""
import os
from urllib.parse import quote

import requests


class WebHdfsError(RuntimeError):
    pass


class WebHdfsNotFound(WebHdfsError):
    pass


class WebHdfsStore:
    def __init__(self, base_url, root="/telecom-files", user="hadoop", timeout=45):
        self.base_url = base_url.rstrip("/")
        self.root = "/" + root.strip("/")
        self.user = user
        self.timeout = float(timeout)

    def _url(self, path):
        return f"{self.base_url}/webhdfs/v1/{quote(path.lstrip('/'), safe='/')}"

    def _params(self, op, **extra):
        return {"op": op, "user.name": self.user, **extra}

    @staticmethod
    def _check(response, expected, operation):
        if response.status_code != expected:
            raise WebHdfsError(f"WebHDFS {operation} returned {response.status_code}: {response.text[:300]}")

    def version_path(self, logical_path, version):
        return f"{self.root}/{logical_path}/_versions/{int(version)}"

    def write_version(self, logical_path, version, content):
        object_path = self.version_path(logical_path, version)
        parent = object_path.rsplit("/", 1)[0]
        mkdir = requests.put(self._url(parent), params=self._params("MKDIRS"), timeout=self.timeout)
        self._check(mkdir, 200, "MKDIRS")

        create = requests.put(self._url(object_path),
                              params=self._params("CREATE", overwrite="false", replication="2"),
                              allow_redirects=False, timeout=self.timeout)
        if create.status_code == 307:
            location = create.headers.get("Location")
            if not location:
                raise WebHdfsError("WebHDFS CREATE redirect did not include a DataNode URL")
            uploaded = requests.put(location, data=content, headers={"Content-Type": "application/octet-stream"},
                                    timeout=self.timeout)
            self._check(uploaded, 201, "CREATE upload")
        elif create.status_code == 201 and not content:
            pass
        elif create.status_code == 201:
            raise WebHdfsError("WebHDFS CREATE completed without redirecting the non-empty file body")
        elif create.status_code in (400, 403):
            # Retries after uncertain gateway outcomes are safe only for identical bytes.
            existing = self.read_version(logical_path, version)
            if existing != content:
                raise WebHdfsError(f"HDFS version path already exists with different content: {object_path}")
        else:
            raise WebHdfsError(f"WebHDFS CREATE returned {create.status_code}: {create.text[:300]}")
        return object_path

    def read_version(self, logical_path, version):
        response = requests.get(self._url(self.version_path(logical_path, version)),
                                params=self._params("OPEN"), timeout=self.timeout)
        if response.status_code == 404:
            raise WebHdfsNotFound(f"HDFS object is missing: {self.version_path(logical_path, version)}")
        self._check(response, 200, "OPEN")
        return response.content

    def status(self):
        response = requests.get(self._url(self.root), params=self._params("GETFILESTATUS"), timeout=self.timeout)
        if response.status_code == 404:
            mkdir = requests.put(self._url(self.root), params=self._params("MKDIRS"), timeout=self.timeout)
            self._check(mkdir, 200, "MKDIRS root")
            response = requests.get(self._url(self.root), params=self._params("GETFILESTATUS"), timeout=self.timeout)
        self._check(response, 200, "GETFILESTATUS")
        return {"available": True, "filesystem": "HDFS", "root": self.root,
                "replication_factor": 2, "root_status": response.json().get("FileStatus", {})}


HDFS_URL = os.getenv("HDFS_WEBHDFS_URL", "").strip()
HDFS_STORE = (WebHdfsStore(HDFS_URL,
                           root=os.getenv("HDFS_ROOT", "/telecom-files"),
                           user=os.getenv("HDFS_USER", "hadoop"),
                           timeout=os.getenv("HDFS_TIMEOUT", "45")) if HDFS_URL else None)
