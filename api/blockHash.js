const { hexToBytes, buildDagWindow } = require("./_rpc");

module.exports = async function handler(req, res) {
  try {
    const blockHash = req.query && req.query.blockHash;
    if (!blockHash) {
      res.status(400).json({ error: "missing parameter: blockHash" });
      return;
    }
    const heightDifference = parseInt((req.query && req.query.heightDifference) || "20", 10);
    const data = await buildDagWindow([hexToBytes(blockHash)], heightDifference);
    res.setHeader("Cache-Control", "s-maxage=10, stale-while-revalidate=30");
    res.status(200).json(data);
  } catch (err) {
    res.status(400).json({ error: String(err.message || err) });
  }
};
