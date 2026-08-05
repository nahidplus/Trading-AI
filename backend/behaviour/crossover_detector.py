class CrossoverDetector:

    def __init__(self, ema7, ema25):
        self.ema7 = ema7
        self.ema25 = ema25


    def find_latest_cross(self):

        if len(self.ema7) < 2 or len(self.ema25) < 2:
            return None


        latest = None


        for i in range(1, len(self.ema7)):

            previous_diff = (
                self.ema7[i-1]
                -
                self.ema25[i-1]
            )

            current_diff = (
                self.ema7[i]
                -
                self.ema25[i]
            )


            # Down -> Up
            if previous_diff <= 0 and current_diff > 0:

                latest = {
                    "direction": "UP",
                    "index": i
                }


            # Up -> Down
            elif previous_diff >= 0 and current_diff < 0:

                latest = {
                    "direction": "DOWN",
                    "index": i
                }


        if latest:

            candles_ago = (
                len(self.ema7)
                -
                1
                -
                latest["index"]
            )

            latest["candles_ago"] = candles_ago

            return latest


        return None