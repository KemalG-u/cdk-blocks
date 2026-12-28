import Foundation
import BlocksRuntime


public nonisolated struct Handles: Codable {
    public let channel: RealtimeChannel<Note>
    public let client: OIDCClient<String>
    public let download: FileDownloadHandle
    public let maybeWidget: JSONValue?
    public let upload: FileUploadHandle
    public let widget: JSONValue

    enum CodingKeys: String, CodingKey {
        case channel
        case client
        case download
        case maybeWidget
        case upload
        case widget
    }

    public func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(self.channel, forKey: .channel)
        try c.encode(self.client, forKey: .client)
        try c.encode(self.download, forKey: .download)
        try c.encodeIfPresent(self.maybeWidget, forKey: .maybeWidget)
        try c.encode(self.upload, forKey: .upload)
        try c.encode(self.widget, forKey: .widget)
    }

    public init(channel: RealtimeChannel<Note>, client: OIDCClient<String>, download: FileDownloadHandle, maybeWidget: JSONValue? = nil, upload: FileUploadHandle, widget: JSONValue) {
        self.channel = channel
        self.client = client
        self.download = download
        self.maybeWidget = maybeWidget
        self.upload = upload
        self.widget = widget
    }
}

public nonisolated struct Note: Codable, Sendable {
    public let text: String

    public init(text: String) {
        self.text = text
    }
}