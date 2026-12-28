package com.example.app

import com.aws.blocks.kotlin.Blocks
import com.aws.blocks.kotlin.BlocksClient
import com.aws.blocks.kotlin.BlocksRequest
import com.aws.blocks.kotlin.exceptions.TransportException
import com.aws.blocks.kotlin.oidc.OidcClient
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.decodeFromJsonElement

public class Api(
  private val client: BlocksClient,
) {
  public suspend fun getHandles(): Handles {
    val request = BlocksRequest(method = "api.getHandles", params = emptyList(), id = BlocksRequest.nextId())
    val result = client.execute(request)
    if (result is JsonNull) throw TransportException("Unexpected null result for api.getHandles")
    return OidcClient.json(client, "blocks-fixture://auth").decodeFromJsonElement(result)
  }
}

public val Blocks.api: Api
  get() = Api(client())
