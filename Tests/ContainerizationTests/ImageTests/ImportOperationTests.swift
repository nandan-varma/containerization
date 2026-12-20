//===----------------------------------------------------------------------===//
// Copyright © 2026 Apple Inc. and the Containerization project authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//===----------------------------------------------------------------------===//

import ContainerizationError
import ContainerizationExtras
import ContainerizationOCI
@preconcurrency import Crypto
import Foundation
import NIO
import Testing

@testable import Containerization

@Suite
final class ImportOperationTests {
    private let dir: URL
    private let contentStore: LocalContentStore

    init() throws {
        self.dir = FileManager.default.uniqueTemporaryDirectory(create: true)
        self.contentStore = try LocalContentStore(path: dir)
    }

    deinit {
        try? FileManager.default.removeItem(at: dir)
    }

    @Test func finishedLayersSurviveAFailedPull() async throws {
        let image = FakeImage()
        let client = FakeRegistry(image: image, failing: [image.layers[1].descriptor.digest])

        let (id, ingestDir) = try await contentStore.newIngestSession()
        let operation = ImageStore.ImportOperation(name: "test/image", contentStore: contentStore, client: client, ingestDir: ingestDir, maxConcurrentDownloads: 1)
        await #expect(throws: (any Error).self) {
            try await operation.import(root: image.root, matcher: { _ in true })
        }
        // This is what `ImageStore.pull` does when the import fails.
        try await contentStore.cancelIngestSession(id)

        #expect(try await contentStore.get(digest: image.layers[0].descriptor.digest) != nil)
        #expect(try await contentStore.get(digest: image.layers[1].descriptor.digest) == nil)

        // The retry only downloads the layer that is missing.
        client.failing = []
        client.resetFetched()
        let (retryID, retryDir) = try await contentStore.newIngestSession()
        let retry = ImageStore.ImportOperation(name: "test/image", contentStore: contentStore, client: client, ingestDir: retryDir, maxConcurrentDownloads: 1)
        _ = try await retry.import(root: image.root, matcher: { _ in true })
        try await contentStore.completeIngestSession(retryID)

        #expect(client.fetched == [image.layers[1].descriptor.digest])
        for layer in image.layers {
            #expect(try await contentStore.get(digest: layer.descriptor.digest) != nil)
        }
    }

    @Test func layerRemovedByConcurrentCleanupIsRestoredOnCompletion() async throws {
        let image = FakeImage()
        let client = FakeRegistry(image: image, failing: [])
        // Simulates `image prune` running while the pull is still downloading its second layer.
        client.beforeFetch = { [contentStore] digest in
            if digest == image.layers[1].descriptor.digest {
                _ = try await contentStore.delete(keeping: [])
            }
        }

        let (id, ingestDir) = try await contentStore.newIngestSession()
        let operation = ImageStore.ImportOperation(name: "test/image", contentStore: contentStore, client: client, ingestDir: ingestDir, maxConcurrentDownloads: 1)
        _ = try await operation.import(root: image.root, matcher: { _ in true })
        try await contentStore.completeIngestSession(id)

        for layer in image.layers {
            #expect(try await contentStore.get(digest: layer.descriptor.digest) != nil)
        }
    }
}

private struct FakeLayer {
    let data: Data
    let descriptor: Descriptor
}

/// An index with one manifest, one config and two layers that are large enough to be fetched as blobs.
private struct FakeImage {
    let layers: [FakeLayer]
    let blobs: [String: Data]
    let root: Descriptor

    init() {
        var blobs: [String: Data] = [:]

        func descriptor(_ data: Data, mediaType: String, platform: ContainerizationOCI.Platform? = nil) -> Descriptor {
            let digest = SHA256.hash(data: data).digestString
            blobs[digest] = data
            return Descriptor(mediaType: mediaType, digest: digest, size: Int64(data.count), platform: platform)
        }

        let layers = (0..<2).map { index -> FakeLayer in
            let data = Data(repeating: UInt8(index + 1), count: Int(1.mib()) + 1)
            return FakeLayer(data: data, descriptor: descriptor(data, mediaType: MediaTypes.imageLayer))
        }
        let config = descriptor(Data(#"{"architecture":"arm64","os":"linux"}"#.utf8), mediaType: MediaTypes.imageConfig)
        let manifest = Manifest(config: config, layers: layers.map { $0.descriptor })
        let platform = ContainerizationOCI.Platform(arch: "arm64", os: "linux")
        let manifestDescriptor = descriptor(try! JSONEncoder().encode(manifest), mediaType: MediaTypes.imageManifest, platform: platform)
        let index = Index(manifests: [manifestDescriptor])

        self.layers = layers
        self.root = descriptor(try! JSONEncoder().encode(index), mediaType: MediaTypes.index)
        self.blobs = blobs
    }
}

private final class FakeRegistry: ContentClient, @unchecked Sendable {
    private let image: FakeImage
    private let lock = NSLock()
    private var _failing: Set<String>
    private var _fetched: [String] = []
    private var _beforeFetch: (@Sendable (String) async throws -> Void)?

    init(image: FakeImage, failing: Set<String>) {
        self.image = image
        self._failing = failing
    }

    var failing: Set<String> {
        get { lock.withLock { _failing } }
        set { lock.withLock { _failing = newValue } }
    }

    var beforeFetch: (@Sendable (String) async throws -> Void)? {
        get { lock.withLock { _beforeFetch } }
        set { lock.withLock { _beforeFetch = newValue } }
    }

    /// Digests of the blobs that were downloaded with `fetchBlob`.
    var fetched: [String] {
        lock.withLock { _fetched }
    }

    func resetFetched() {
        lock.withLock { _fetched = [] }
    }

    func fetch<T: Codable>(name: String, descriptor: Descriptor) async throws -> T {
        try JSONDecoder().decode(T.self, from: try await fetchData(name: name, descriptor: descriptor))
    }

    func fetchData(name: String, descriptor: Descriptor) async throws -> Data {
        guard let data = image.blobs[descriptor.digest] else {
            throw ContainerizationError(.notFound, message: "no such blob \(descriptor.digest)")
        }
        return data
    }

    func fetchBlob(name: String, descriptor: Descriptor, into file: URL, progress: ProgressHandler?) async throws -> (Int64, SHA256Digest) {
        try await beforeFetch?(descriptor.digest)
        if failing.contains(descriptor.digest) {
            throw ContainerizationError(.internalError, message: "connection dropped while downloading \(descriptor.digest)")
        }
        let data = try await fetchData(name: name, descriptor: descriptor)
        try data.write(to: file)
        lock.withLock { _fetched.append(descriptor.digest) }
        return (Int64(data.count), SHA256.hash(data: data))
    }

    func push<T: Sendable & AsyncSequence>(
        name: String,
        ref: String,
        descriptor: Descriptor,
        streamGenerator: () throws -> T,
        progress: ProgressHandler?
    ) async throws where T.Element == ByteBuffer {
        throw ContainerizationError(.unsupported, message: "push is not used by these tests")
    }
}
