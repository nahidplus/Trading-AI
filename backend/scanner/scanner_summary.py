class ScannerSummary:

    def __init__(self):

        self.alert_count = 0

        self.filtered = 0

        self.no_cross = 0

        self.errors = 0

        self.pairs_scanned = 0


    def add_pair(self):

        self.pairs_scanned += 1


    def add_alert(self):

        self.alert_count += 1


    def add_filtered(self):

        self.filtered += 1


    def add_no_cross(self):

        self.no_cross += 1


    def add_error(self):

        self.errors += 1


    def print(self):

        print()

        print("=" * 60)

        print("SCAN SUMMARY")

        print("=" * 60)

        print()

        print(

            f"Pairs Scanned : {self.pairs_scanned}"

        )

        print(

            f"Alert YES     : {self.alert_count}"

        )

        print(

            f"Filtered      : {self.filtered}"

        )

        print(

            f"No Cross      : {self.no_cross}"

        )

        print(

            f"Errors        : {self.errors}"

        )

        print()

        print("=" * 60)