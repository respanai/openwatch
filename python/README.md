# OpenWatch for Python

Use Python 3.11–3.14.

```sh
python -m pip install "openwatch==0.1.0a12"
```

OpenWatch alpha.12 uses the Respan SDK for Span-03 requests. The package manager resolves this dependency automatically. `watch()` uploads the original file to `/v1/streams/videos` by default. Set `RESPAN_API_KEY` on the server.

## Watch a video

Save the [sample clip](https://www.respan.ai/blog/span-03-feed.mp4) as `wildlife.mp4`. The SDK uploads the original file and yields the elapsed time in seconds and answers for each processed frame.

```python
from openwatch import OpenWatch

with OpenWatch() as client:
    for result in client.watch("wildlife.mp4", "Is an animal visible?"):
        print(result.t, result.answers)
```

[Full Python guide](https://openwatch.dev/docs/sdks/python/) · [Multiple questions](https://openwatch.dev/docs/quickstart/#ask-several-questions-at-once) · [Media setup](https://openwatch.dev/docs/guides/vp9-source/) · [Migration guide](https://openwatch.dev/docs/quickstart/#upgrading-to-alpha12)
