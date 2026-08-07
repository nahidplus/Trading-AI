class AlertManager:

    def __init__(self):

        self.triggered = []

    def reset(self):

        self.triggered.clear()

    def process(

        self,

        timeframe,

        result

    ):

        if result["status"] != "SAVED":

            return

        if result["alert"]:

            self.triggered.append(timeframe)

    def has_alert(self):

        return len(self.triggered) > 0

    def trigger_text(self):

        if not self.triggered:

            return "None"

        return ", ".join(self.triggered)

    def trigger_list(self):

        return self.triggered.copy()