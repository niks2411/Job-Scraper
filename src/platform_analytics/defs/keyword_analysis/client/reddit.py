import requests
from typing import List

REDDIT_SUBREDDIT_SEARCH_URL = "https://www.reddit.com/r/{subreddit}/search.json"
subreddits = ["resumes", "ResumeExperts", "interviewpreparations", "jobsearchhacks"]


def is_valid_reddit_post(logger, subreddit: str, post: dict):
    logger.info(f"Checking post {post.get('permalink')} validity for subreddit {subreddit}")
    subreddit_prefix = "/r/{subreddit}".format(subreddit=subreddit)
    if post.get('permalink', "").startswith(subreddit_prefix):
        return True
    return False


def fetch_reddit_posts(logger, subreddit: str, keyword: str, limit: int = 100) -> List[dict]:
    url = REDDIT_SUBREDDIT_SEARCH_URL.format(subreddit=subreddit)
    params = {
        "q": keyword,
        "sort": "top",
        "t": "year",
        "limit": limit,
        "restrict_sr": False,
    }

    response = requests.get(
        url,
        params=params,
        headers={
            "User-Agent": "meracareer-seo-bot/1.0"
        },
        timeout=10,
    )
    response.raise_for_status()

    data = response.json()
    posts = []

    for child in data["data"]["children"]:
        post = child["data"]
        if is_valid_reddit_post(logger, subreddit, post):
            posts.append(
                {
                    "title": post.get("title"),
                    "score": post.get("score", 0),
                    "comments": post.get("num_comments", 0),
                    "subreddit": post.get("subreddit"),
                    "url": f"https://www.reddit.com{post.get('permalink')}",
                    "created_utc": post.get("created_utc"),
                }
            )

    return posts
