from config.watchlist_builder import WatchlistBuilder

builder = WatchlistBuilder()

watchlist = builder.build()

print()

print("Total:")

print(len(watchlist))

print()

for symbol in watchlist[:20]:

    print(symbol)