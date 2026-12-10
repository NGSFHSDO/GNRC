"""RSS를 분산 확인하고 이미지 없이 헤드리스 Chrome으로 본문을 저장합니다."""

import json
from urllib.parse import urldefrag, urlsplit

from selenium.common.exceptions import TimeoutException, WebDriverException
from selenium.webdriver.chrome.options import Options

from test import BrowserCollector, RateLimitedError
from test_2 import main


class HeaderAwareBrowserCollector(BrowserCollector):
    def navigate(self, url):
        self.google_documents = {}
        self.retry_headers = {}
        try:
            frame_tree = self.driver.execute_cdp_cmd("Page.getFrameTree", {})
            self.main_frame_id = frame_tree["frameTree"]["frame"]["id"]
        except WebDriverException:
            self.main_frame_id = None

        try:
            super().navigate(url)
        except TimeoutException:
            self.check_google_429()
            raise
        self.check_google_429()

    def read_google_responses(self):
        if self.main_frame_id is None:
            return
        try:
            entries = self.driver.get_log("performance")
        except WebDriverException:
            return

        for entry in entries:
            event = json.loads(entry["message"])["message"]
            method = event["method"]
            params = event["params"]
            if method == "Network.responseReceived":
                if params.get("frameId") != self.main_frame_id or params.get("type") != "Document":
                    continue
                response = params["response"]
                url = response["url"]
                if urlsplit(url).hostname not in self.GOOGLE_HOSTS:
                    continue
                key = (params["requestId"], response["status"])
                self.google_documents[key] = urldefrag(url).url
                self.remember_retry_header(key, response["headers"])
            elif method == "Network.responseReceivedExtraInfo":
                key = (params["requestId"], params["statusCode"])
                self.remember_retry_header(key, params["headers"])

    def remember_retry_header(self, key, headers):
        for name, value in headers.items():
            if name.lower() == "retry-after":
                self.retry_headers[key] = str(value)
                break

    def check_google_429(self):
        self.read_google_responses()
        for key in reversed(self.google_documents):
            if key[1] == 429:
                raise RateLimitedError("Google 기사 페이지 요청 제한(429)", retry_after=self.retry_headers.get(key))

    def publisher_ready(self, driver):
        try:
            ready = super().publisher_ready(driver)
        except RateLimitedError as error:
            self.read_google_responses()
            try:
                current_url = urldefrag(driver.current_url).url
            except WebDriverException:
                raise error from None
            for key, url in reversed(self.google_documents.items()):
                if url == current_url:
                    error.retry_after = self.retry_headers.get(key)
                    break
            raise
        if not ready:
            self.check_google_429()
        return ready


def create_browser():
    options = Options()
    options.add_argument("--headless")
    options.add_experimental_option("prefs", {"profile.managed_default_content_settings.images": 2})
    options.set_capability("goog:loggingPrefs", {"performance": "ALL"})
    return HeaderAwareBrowserCollector(options=options)


if __name__ == "__main__":
    main(
        browser_factory=create_browser,
        stagger_rss=True,
        fallback_delays=(10 * 60, 20 * 60, 30 * 60),
    )
