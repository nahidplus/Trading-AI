from typing import List, Dict


class EMABehaviorAnalyzer:

    def __init__(self, ema7: List[float], ema25: List[float]):
        if len(ema7) != len(ema25):
            raise ValueError("EMA7 and EMA25 length must be equal.")

        if len(ema7) < 5:
            raise ValueError("Minimum 5 EMA values required.")

        self.ema7 = ema7
        self.ema25 = ema25

    # ----------------------------------
    # Current Gap (%)
    # ----------------------------------

    def gap_distance(self) -> Dict:

        current_gap = abs(self.ema7[-1] - self.ema25[-1])

        gap_percent = (
            current_gap / self.ema25[-1] * 100
            if self.ema25[-1] != 0
            else 0
        )

        return {
            "gap": round(current_gap, 8),
            "gap_percent": round(gap_percent, 4)
        }

    # ----------------------------------
    # Gap Closing Speed
    # ----------------------------------

    def gap_closing_speed(self) -> Dict:

        gaps = [
            abs(a - b)
            for a, b in zip(self.ema7, self.ema25)
        ]

        previous = gaps[-2]
        current = gaps[-1]

        speed = previous - current

        if speed > 0:
            direction = "CLOSING"

        elif speed < 0:
            direction = "OPENING"

        else:
            direction = "FLAT"

        return {
            "direction": direction,
            "speed": round(speed, 8)
        }

    # ----------------------------------
    # EMA Energy
    # ----------------------------------

    def ema_energy(self):

        ema7_move = self.ema7[-1] - self.ema7[-5]

        ema25_move = self.ema25[-1] - self.ema25[-5]

        energy = abs(ema7_move) + abs(ema25_move)

        if energy > 1:
            quality = "EXPLOSIVE"

        elif energy > 0.5:
            quality = "STRONG"

        elif energy > 0.15:
            quality = "MEDIUM"

        else:
            quality = "LOW"

        return {
            "energy": round(energy, 6),
            "quality": quality
        }

    # ----------------------------------
    # Cross Probability (Temporary)
    # ----------------------------------

    def cross_probability(self):

        gap = self.gap_distance()

        speed = self.gap_closing_speed()

        energy = self.ema_energy()

        score = 0

        # Gap

        if gap["gap_percent"] < 0.15:
            score += 40

        elif gap["gap_percent"] < 0.30:
            score += 30

        elif gap["gap_percent"] < 0.60:
            score += 20

        else:
            score += 5

        # Closing

        if speed["direction"] == "CLOSING":

            if speed["speed"] > 0:
                score += 30

        # Energy

        if energy["quality"] == "EXPLOSIVE":
            score += 30

        elif energy["quality"] == "STRONG":
            score += 22

        elif energy["quality"] == "MEDIUM":
            score += 15

        else:
            score += 5

        return {
            "score": score,
            "gap": gap,
            "speed": speed,
            "energy": energy
        }