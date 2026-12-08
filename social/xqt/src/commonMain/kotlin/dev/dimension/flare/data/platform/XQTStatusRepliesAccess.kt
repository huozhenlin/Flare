package dev.dimension.flare.data.platform

import dev.dimension.flare.data.datasource.microblog.paging.PagingRequest
import dev.dimension.flare.data.datasource.xqt.ArticleCommentsRemoteMediator
import dev.dimension.flare.data.network.xqt.XQTService
import dev.dimension.flare.model.MicroBlogKey
import dev.dimension.flare.model.xqtHost
import dev.dimension.flare.ui.model.UiTimelineV2
import kotlinx.coroutines.flow.flowOf

/** One page of conversation replies for a status, plus the cursor for the next page. */
public class XQTStatusRepliesPage(
    public val items: List<UiTimelineV2>,
    public val nextCursor: String?,
)

/**
 * Loads replies of one status through the same `TweetDetail` GraphQL call the status
 * detail screen uses, so the per-account proxy policy (ProxyRef.forAccount) applies.
 * The focal status itself is included by upstream and is filtered out by callers.
 */
public suspend fun xqtStatusReplies(
    accountKey: MicroBlogKey,
    chocolate: String,
    statusId: String,
    cursor: String?,
    pageSize: Int,
): XQTStatusRepliesPage {
    val service = XQTService(flowOf(chocolate), accountKey)
    val mediator =
        ArticleCommentsRemoteMediator(
            statusKey = MicroBlogKey(id = statusId, host = xqtHost),
            service = service,
            accountKey = accountKey,
        )
    val page =
        mediator.load(
            pageSize,
            cursor?.let(PagingRequest::Append) ?: PagingRequest.Refresh,
        )
    return XQTStatusRepliesPage(items = page.data, nextCursor = page.nextKey)
}
