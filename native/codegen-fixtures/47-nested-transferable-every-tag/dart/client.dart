// GENERATED CODE — DO NOT MODIFY BY HAND
// Generator: blocks-codegen
// Source: test v1.0.0
// Requires blocks_runtime 1.0.0 or later.
// ignore_for_file: constant_identifier_names
// dart format width=80

import 'package:blocks_runtime/blocks_runtime.dart';
export 'package:blocks_runtime/blocks_runtime.dart'
    show
        ApiException,
        BlocksClient,
        BlocksException,
        ClientClosedException,
        InMemorySessionStore,
        SessionStore,
        TransportException,
        isBlocksError;
export 'package:blocks_runtime/blocks_runtime.dart'
    show
        RealtimeChannel,
        FileDownloadHandle,
        FileUploadHandle,
        FileTransferException,
        RealtimeException,
        RealtimeChannelClosedException,
        RealtimeConnectionException,
        RealtimeSubscriptionEndedException,
        TransferableException,
        InvalidDescriptorException;
export 'package:blocks_runtime/blocks_runtime.dart'
    show
        OidcClient,
        OidcAuthState,
        OidcSignedIn,
        OidcSignedOut,
        OidcLoading,
        OidcUser,
        TokenStore,
        InMemoryTokenStore,
        AuthProvider,
        BrowserLauncher,
        ProviderConfig;

// --- Models ---

class Note {
  final String text;

  const Note({required this.text});

  factory Note.fromJson(Map<String, dynamic> json) {
    return Note(text: json['text'] as String);
  }

  Map<String, dynamic> toJson() {
    return {'text': text};
  }

  @override
  bool operator ==(Object other) =>
      identical(this, other) || other is Note && text == other.text;

  @override
  int get hashCode => text.hashCode;

  @override
  String toString() => 'Note(text: $text)';
}

// --- API Namespaces ---

class Handles {
  final RealtimeChannel<Note> channel;
  final FileDownloadHandle download;
  final FileUploadHandle upload;
  final OidcClient client;
  final dynamic widget;
  final dynamic maybeWidget;

  const Handles({
    required this.channel,
    required this.download,
    required this.upload,
    required this.client,
    required this.widget,
    this.maybeWidget,
  });

  factory Handles.fromJson(Map<String, dynamic> json, BlocksClient client) {
    return Handles(
      channel: RealtimeChannel.fromJson(
        json['channel'] as Map<String, dynamic>,
        (json) => Note.fromJson(json),
      ),
      download: FileDownloadHandle.fromJson(
        json['download'] as Map<String, dynamic>,
      ),
      upload: FileUploadHandle.fromJson(json['upload'] as Map<String, dynamic>),
      client: OidcClient.fromJson(
        json['client'] as Map<String, dynamic>,
        baseUrl: client.baseUrl,
        tokenStore: client.tokenStore,
        sessionStore: client.sessionStore,
      ),
      widget: json['widget'],
      maybeWidget: json['maybeWidget'],
    );
  }

  Map<String, dynamic> toJson() {
    return {
      'channel': channel,
      'download': download,
      'upload': upload,
      'client': client,
      'widget': widget,
      if (maybeWidget != null) 'maybeWidget': maybeWidget,
    };
  }

  @override
  bool operator ==(Object other) =>
      identical(this, other) ||
      other is Handles &&
          channel == other.channel &&
          download == other.download &&
          upload == other.upload &&
          client == other.client &&
          blocksDeepEquals(widget, other.widget) &&
          blocksDeepEquals(maybeWidget, other.maybeWidget);

  @override
  int get hashCode => Object.hash(
    channel,
    download,
    upload,
    client,
    blocksDeepHash(widget),
    blocksDeepHash(maybeWidget),
  );

  @override
  String toString() =>
      'Handles(channel: $channel, download: $download, upload: $upload, client: $client, widget: $widget, maybeWidget: $maybeWidget)';
}

class Api {
  final BlocksClient _client;
  Api(this._client);

  Future<Handles> getHandles() async {
    final result = await _client.call('api.getHandles', const <dynamic>[]);
    return Handles.fromJson(result as Map<String, dynamic>, _client);
  }
}

// --- CDK Blocks Client ---

class Blocks {
  late final Api api;
  late final BlocksClient _client;

  Blocks({required String baseUrl, SessionStore? sessionStore}) {
    final client = BlocksClient(baseUrl: baseUrl, sessionStore: sessionStore);
    _client = client;
    api = Api(client);
  }

  /// Closes the client. A call after this throws a [ClientClosedException],
  /// and so does an `OidcClient` one of its calls returned. Closing twice
  /// does nothing more.
  void close() => _client.close();
}
