# Notes

Team: Yesbol Tynyshtykbay, Alimzhan Kuandykov

**How to run my image:**

git clone https://github.com/soyanaro/cdc-lab2.git
cd cdc-lab2
export IMAGE=ghcr.io/soyanaro/cdc-lab2:$(git rev-parse HEAD)
docker pull "$IMAGE"
docker compose up -d

**One design decision and why:**

We used separate FIFO queues and background threads for each peer. This allows our server to respond to clients immediately without waiting for other nodes. If a connection fails, the worker retries the request until it succeeds. Separate queues prevent one unavailable node from blocking communication with other nodes. FIFO ordering also helps maintain the correct order of money transfers and snapshot markers.

**One bug I had, how I found it, and a link to the commit that fixed it:**

During Part 4, we accidentally removed the /receive endpoint while adding the /replicate endpoint. We found this problem during code review. Without this endpoint, nodes could not receive chat messages. We noticed this during code review and restored the missing endpoint before committing the changes.

https://github.com/soyanaro/cdc-lab2/commit/c4f6e14