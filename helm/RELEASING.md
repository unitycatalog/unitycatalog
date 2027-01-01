# Releasing the Helm chart

Every Unity Catalog release X.Y.Z, patch releases included, publishes the chart with the same version. The chart runs
the server image `unitycatalog/unitycatalog:vX.Y.Z` and the UI image `unitycatalog/unitycatalog-ui:vX.Y.Z`, so both
images must be on Docker Hub before the chart is pushed.

Only the release managers push to the `unitycatalog` Docker Hub organization, and only they should have write access to
its repositories. The release managers are the owners of `/helm/` in
[`.github/CODEOWNERS`](../.github/CODEOWNERS).

## Bump the pinned helper images

The chart's helper images are pinned by digest in `helm/values.yaml`, so a release always runs the same images: Alpine
for the config init container and the create-users job, and busybox for the UI init container and the `helm test` pod.
Before you cut the release branch, update both to their latest stable release in a pull request to `main`, and merge it
first so the branch, its release candidates, and the final tag all carry the same digests. Don't bump them on the
release branch, which would change a dependency after the release candidates were tested. Inspect the exact tags you
pin, for example `docker buildx imagetools inspect alpine:3.24.2` and `docker buildx imagetools inspect busybox:1.37.0`,
not floating tags such as `alpine:3`, which can move to a newer release than the tag you write in `values.yaml`.

## Publish the images

The chart needs the server image `unitycatalog/unitycatalog:vX.Y.Z` and the UI image
`unitycatalog/unitycatalog-ui:vX.Y.Z`, each for `linux/amd64` and `linux/arm64`, pushed before the chart. Publish the UI
image with every release, even when `ui/` didn't change.

Build and test both images with the [Release images](../.github/workflows/release-images.yml) workflow. Run it by
hand from the `main` branch. It builds the images from the release tag with no build args, runs them on both
platforms, installs the chart with them on `linux/amd64`, and uploads them as OCI archives, kept for 7 days. It pushes
nothing. A new run builds new images with new digests, so publish from the run you checked. To resume after a partial
publish, rerun the publish block with the same run id while its archives are still available.

```sh
gh workflow run release-images.yml --repo unitycatalog/unitycatalog --ref main -f tag=vX.Y.Z
```

When the run passes, take its id from `gh run list --repo unitycatalog/unitycatalog --workflow release-images.yml`,
download the archives and push them unchanged, so Docker Hub serves the images the run tested. The block uses `gh`,
`shasum` and `skopeo`. Before publishing, authenticate with `skopeo login docker.io`, and run the block from a checkout
that has the tag `vX.Y.Z`. The block stops before it pushes anything unless the run is a successful `Release images`
run started by hand, both images were built from the tag's commit, and both checksums match. It downloads into a new
temporary directory, so archives from an earlier release are never reused, and removes the directory when it ends.

```sh
(
  set -e
  tag=vX.Y.Z
  run_id=<run-id>
  dir=$(mktemp -d)
  trap 'rm -rf "$dir"' EXIT
  [ "$(gh run view "$run_id" --repo unitycatalog/unitycatalog --json workflowName,event,conclusion \
    -q '.workflowName + " " + .event + " " + .conclusion')" = "Release images workflow_dispatch success" ]
  gh run download "$run_id" --repo unitycatalog/unitycatalog --dir "$dir"
  want=$(git rev-parse --verify "refs/tags/$tag^{commit}")
  for image in unitycatalog unitycatalog-ui; do
    [ "$(cat "$dir/$image-oci/$image.commit")" = "$want" ]
    (cd "$dir/$image-oci" && shasum -a 256 -c "$image.oci.tar.sha256")
  done
  for image in unitycatalog unitycatalog-ui; do
    skopeo copy --all --preserve-digests "oci-archive:$dir/$image-oci/$image.oci.tar" \
      "docker://docker.io/unitycatalog/$image:$tag"
  done
)
```

The run summary lists each image's digest, and `docker buildx imagetools inspect unitycatalog/<image>:vX.Y.Z` must
show the same one.

## Publish the chart

Run this from the release tag `vX.Y.Z`, after the images are on Docker Hub. The block stops before packaging or pushing
unless `HEAD` is the tag's commit.

```sh
(
  set -e
  version=X.Y.Z
  want=$(git rev-parse --verify "refs/tags/v$version^{commit}")
  [ "$(git rev-parse --verify HEAD)" = "$want" ]
  helm/package-chart.sh "$version"
  helm registry login registry-1.docker.io
  helm push "unitycatalog-chart-$version.tgz" oci://registry-1.docker.io/unitycatalog
)
```

`package-chart.sh` sets the chart version to X.Y.Z and the app version to vX.Y.Z. Don't edit `Chart.yaml` for a
release.

## Verify

Check that every image the published chart runs exists, including the UI, which is off by default. The check, written
for bash or zsh, runs Helm with empty credential files, so it fetches the chart logged out and also confirms that the
chart is public. Helm also uses the credentials from `docker login`, so `helm registry logout` alone isn't enough. The
images are inspected with your usual Docker setup, so `docker buildx` is found wherever it is installed.

```bash
images=$(HELM_REGISTRY_CONFIG="$(mktemp -d)/config.json" DOCKER_CONFIG="$(mktemp -d)" \
  helm template uc oci://registry-1.docker.io/unitycatalog/unitycatalog-chart --version X.Y.Z --set ui.enabled=true \
  | sed -n 's/^ *image: "\{0,1\}\([^"]*\)"\{0,1\}$/\1/p' | sort -u)
missing=0
while read -r image; do
  [ -n "$image" ] || continue
  docker buildx imagetools inspect "$image" > /dev/null || { echo "Missing: $image"; missing=1; }
done <<< "$images"
[ -n "$images" ] && [ "$missing" = 0 ] && echo "All images exist"
```
