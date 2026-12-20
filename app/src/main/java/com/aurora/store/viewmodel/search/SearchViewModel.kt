/*
 * SPDX-FileCopyrightText: 2026 Aurora OSS
 * SPDX-FileCopyrightText: 2021 Rahul Kumar Patel <whyorean@gmail.com>
 * SPDX-FileCopyrightText: 2025 The Calyx Institute
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

package com.aurora.store.viewmodel.search

import android.util.Log
import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import androidx.paging.PagingData
import androidx.paging.cachedIn
import androidx.paging.filter
import com.aurora.extensions.TAG
import com.aurora.extensions.requiresGMS
import com.aurora.gplayapi.PlayClient
import com.aurora.gplayapi.PlayException
import com.aurora.gplayapi.api.SearchSuggestion
import com.aurora.gplayapi.model.App
import com.aurora.gplayapi.model.BundleCursor
import com.aurora.gplayapi.model.StreamBundle
import com.aurora.gplayapi.web.WebPlayClient
import com.aurora.store.AuroraApp
import com.aurora.store.data.PageResult
import com.aurora.store.data.event.AuthEvent
import com.aurora.store.data.model.SearchFilter
import com.aurora.store.data.paging.GenericPagingSource.Companion.manualPager
import com.aurora.store.data.providers.AuthProvider
import dagger.hilt.android.lifecycle.HiltViewModel
import java.net.URLEncoder
import javax.inject.Inject
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.launchIn
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.OkHttpClient
import okhttp3.Request

@HiltViewModel
class SearchViewModel @Inject constructor(
    val authProvider: AuthProvider,
    private val webPlayClient: WebPlayClient,
    private val playClient: PlayClient,
    private val okHttpClient: OkHttpClient
) : ViewModel() {

    private val _suggestions = MutableStateFlow<List<SearchSuggestion>>(emptyList())
    val suggestions = _suggestions.asStateFlow()

    private var searchJob: Job? = null

    private val searchFilter = MutableStateFlow(SearchFilter())
    private val _apps = MutableStateFlow<PagingData<App>>(PagingData.empty())
    val apps = combine(searchFilter, _apps) { filter, pagingData ->
        pagingData.filter { app ->
            when {
                filter.noAds && app.containsAds -> false
                filter.isFree && !app.isFree -> false
                filter.noGMS && app.requiresGMS() -> false
                app.rating.average < filter.minRating -> false
                app.installs < filter.minInstalls -> false
                else -> true
            }
        }
    }.stateIn(viewModelScope, SharingStarted.WhileSubscribed(), PagingData.empty())

    fun filterResults(filter: SearchFilter) {
        searchFilter.value = filter
    }

    fun search(query: String) {
        searchJob?.cancel()
        val trimmedQuery = query.trim()
        var cursor: BundleCursor? = null

        fun StreamBundle.flatApps(): List<App> =
            clusters.flatMap { it.apps }.distinctBy { app -> app.packageName }

        searchJob = manualPager { page ->
            val items = try {
                val bundle = withTimeoutOrNull(SEARCH_TIMEOUT_MS) {
                    when (page) {
                        1 -> runCatching { webPlayClient.search.results(trimmedQuery) }
                            .onFailure {
                                if (it is PlayException.Unauthorized) throw it
                                Log.w(TAG, "Web search failed for '$trimmedQuery'", it)
                            }
                            .getOrNull()

                        else -> cursor?.let {
                            runCatching { webPlayClient.search.next(trimmedQuery, it) }
                                .onFailure { err ->
                                    if (err is PlayException.Unauthorized) throw err
                                    Log.w(TAG, "Web search next failed for '$trimmedQuery'", err)
                                }
                                .getOrNull()
                        }
                    }
                }
                cursor = bundle?.next
                var apps = bundle?.flatApps() ?: emptyList()

                // Fallback: if WebPlayClient search timed out, failed, or returned empty on page 1,
                // scrape package IDs from play.google.com HTML and hydrate via playClient.apps.details()
                if (page == 1 && apps.isEmpty()) {
                    Log.i(TAG, "Falling back to Play web HTML + PlayClient search for '$trimmedQuery'")
                    apps = fallbackHtmlSearch(trimmedQuery)
                }

                val exactMatch = if (page == 1) appForPackageName(trimmedQuery) else null
                if (exactMatch != null) {
                    listOf(exactMatch) + apps.filterNot { it.packageName == exactMatch.packageName }
                } else {
                    apps
                }
            } catch (exception: PlayException.Unauthorized) {
                Log.w(TAG, "Search returned ${exception.code}, redirecting to Splash")
                AuroraApp.events.send(AuthEvent.SessionExpired())
                emptyList()
            }
            PageResult(items, hasMore = items.isNotEmpty() && cursor != null)
        }.flow.distinctUntilChanged()
            .cachedIn(viewModelScope)
            .onEach { _apps.value = it }
            .launchIn(viewModelScope)
    }

    private suspend fun fallbackHtmlSearch(query: String): List<App> {
        if (query.isBlank()) return emptyList()
        return try {
            val encoded = URLEncoder.encode(query, Charsets.UTF_8.name())
            val request = Request.Builder()
                .url("https://play.google.com/store/search?q=$encoded&c=apps&hl=en&gl=US")
                .header(
                    "User-Agent",
                    "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 " +
                        "(KHTML, like Gecko) Chrome/126.0.0.0 Mobile Safari/537.36"
                )
                .build()
            val html = withTimeoutOrNull(SEARCH_TIMEOUT_MS) {
                okHttpClient.newCall(request).execute().use { response ->
                    if (response.isSuccessful) response.body.string() else null
                }
            } ?: return emptyList()

            val packageIds = PLAY_DETAILS_PKG_REGEX.findAll(html)
                .map { it.groupValues[1] }
                .filter { PACKAGE_NAME.matches(it) && !it.startsWith("com.google.android.gms") }
                .distinct()
                .take(20)
                .toList()

            if (packageIds.isEmpty()) return emptyList()

            playClient.apps.details(packageIds)
        } catch (exception: PlayException.Unauthorized) {
            throw exception
        } catch (exception: Exception) {
            Log.w(TAG, "Fallback HTML search failed for '$query'", exception)
            emptyList()
        }
    }

    private suspend fun appForPackageName(query: String): App? {
        if (!PACKAGE_NAME.matches(query)) return null
        return try {
            playClient.apps.details(query)
        } catch (exception: PlayException.Unauthorized) {
            throw exception
        } catch (exception: Exception) {
            Log.i(TAG, "No app for package name $query", exception)
            null
        }
    }

    fun fetchSuggestions(query: String) {
        if (query.isBlank()) {
            _suggestions.value = emptyList()
            return
        }
        viewModelScope.launch(Dispatchers.IO) {
            _suggestions.value = withTimeoutOrNull(SUGGESTION_TIMEOUT_MS) {
                runCatching {
                    webPlayClient.search.suggestions(query)
                        .filter { it.title.isNotBlank() }
                        .take(5)
                }.getOrDefault(emptyList())
            } ?: emptyList()
        }
    }

    companion object {
        private const val SEARCH_TIMEOUT_MS = 12_000L
        private const val SUGGESTION_TIMEOUT_MS = 6_000L
        private val PACKAGE_NAME = Regex("^[A-Za-z][A-Za-z0-9_]*(\\.[A-Za-z][A-Za-z0-9_]*)+$")
        private val PLAY_DETAILS_PKG_REGEX = Regex("/store/apps/details\\?id=([A-Za-z0-9._]+)")
    }
}
