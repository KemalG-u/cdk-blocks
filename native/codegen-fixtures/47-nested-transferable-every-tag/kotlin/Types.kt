package com.example.app

import com.aws.blocks.kotlin.filebucket.FileDownloadHandle
import com.aws.blocks.kotlin.filebucket.FileUploadHandle
import com.aws.blocks.kotlin.oidc.AnyProvider
import com.aws.blocks.kotlin.oidc.OidcClient
import com.aws.blocks.kotlin.realtime.RealtimeChannel
import kotlin.String
import kotlinx.serialization.Contextual
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonElement

@Serializable
public data class Handles(
  @Serializable(with = RealtimeChannelNoteSerializer::class)
  public val channel: RealtimeChannel<Note>,
  @Serializable(with = FileDownloadHandleSerializer::class)
  public val download: FileDownloadHandle,
  @Serializable(with = FileUploadHandleSerializer::class)
  public val upload: FileUploadHandle,
  @Contextual
  public val client: OidcClient<AnyProvider>,
  public val widget: JsonElement,
  public val maybeWidget: JsonElement? = null,
)

@Serializable
public data class Note(
  public val text: String,
)
