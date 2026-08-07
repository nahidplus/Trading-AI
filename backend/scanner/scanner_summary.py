class ScannerSummary:

    def __init__(self):

        self.alert_count = 0

        self.old_cross = 0

        self.filtered = 0

        self.no_cross = 0

        self.errors = 0

        self.pairs_scanned = 0


    def add_pair(self):

        self.pairs_scanned += 1


    def add_alert(self):

        self.alert_count += 1


    def add_old_cross(self):

        self.old_cross += 1


    def add_filtered(self):

        self.filtered += 1


    def add_no_cross(self):

        self.no_cross += 1


    def add_error(self):

        self.errors += 1


    def add_results(self, results):

        statuses = [result["status"] for result in results]

        if "ERROR" in statuses:

            self.add_error()

            return

        saved_results = [
            result
            for result in results
            if result["status"] == "SAVED"
        ]

        if any(result["alert"] for result in saved_results):

            self.add_alert()

            return

        if saved_results:

            self.add_old_cross()

            return

        if "FILTERED" in statuses:

            self.add_filtered()

            return

        if all(status == "NO_CROSS" for status in statuses):

            self.add_no_cross()

            return

        self.add_error()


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

            f"Old Cross     : {self.old_cross}"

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
