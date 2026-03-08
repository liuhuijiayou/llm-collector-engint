import { useState } from "react";
import { Search } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Card, CardContent } from "@/components/ui/card";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { matchPrefix } from "../api";
import type { MatchResult } from "../types";

export function PrefixMatch() {
  const [hashes, setHashes] = useState("");
  const [candidates, setCandidates] = useState("");
  const [results, setResults] = useState<MatchResult[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [searched, setSearched] = useState(false);

  const handleSubmit = async () => {
    setError(null);
    setLoading(true);
    setSearched(true);
    try {
      const blockHashes = hashes
        .split(",")
        .map((s) => s.trim())
        .filter((s) => s !== "")
        .map(Number)
        .filter((n) => !isNaN(n));

      if (blockHashes.length === 0) {
        setError("Please enter valid block hashes (comma-separated integers)");
        setResults([]);
        return;
      }

      const candidateIds = candidates
        .split(",")
        .map((s) => s.trim())
        .filter((s) => s !== "");

      const data = await matchPrefix({
        block_hashes: blockHashes,
        candidates: candidateIds.length > 0 ? candidateIds : undefined,
      });

      setResults(data.results ?? []);
    } catch (e) {
      setError(e instanceof Error ? e.message : "Request failed");
      setResults([]);
    } finally {
      setLoading(false);
    }
  };

  return (
    <div className="space-y-4">
      <Card className="bg-card border-border">
        <CardContent className="p-5 space-y-4">
          <div>
            <label className="text-sm font-medium mb-1.5 block">Block Hashes</label>
            <textarea
              className="w-full rounded-md border border-input bg-zinc-900 px-3 py-2 text-sm font-mono placeholder:text-zinc-600 focus:outline-none focus:ring-2 focus:ring-ring min-h-[80px] resize-y"
              placeholder="Enter comma-separated int64 hashes, e.g.: 12345, 67890, 11111"
              value={hashes}
              onChange={(e) => setHashes(e.target.value)}
            />
          </div>
          <div>
            <label className="text-sm font-medium mb-1.5 block">
              Candidate Instance IDs <span className="text-muted-foreground">(optional)</span>
            </label>
            <input
              type="text"
              className="w-full rounded-md border border-input bg-zinc-900 px-3 py-2 text-sm font-mono placeholder:text-zinc-600 focus:outline-none focus:ring-2 focus:ring-ring"
              placeholder="e.g.: engine-1, engine-2"
              value={candidates}
              onChange={(e) => setCandidates(e.target.value)}
            />
          </div>
          <Button onClick={handleSubmit} disabled={loading} className="gap-2">
            <Search className="h-4 w-4" />
            {loading ? "Searching..." : "Match Prefix"}
          </Button>
        </CardContent>
      </Card>

      {error && (
        <Card className="border-red-500/30 bg-red-500/5">
          <CardContent className="p-4 text-sm text-red-400">{error}</CardContent>
        </Card>
      )}

      {searched && !error && (
        <Card className="bg-card border-border">
          <CardContent className="p-0">
            {results.length === 0 ? (
              <div className="p-8 text-center text-muted-foreground text-sm">
                No matches found
              </div>
            ) : (
              <Table>
                <TableHeader>
                  <TableRow className="border-zinc-800 hover:bg-transparent">
                    <TableHead className="text-xs">Instance ID</TableHead>
                    <TableHead className="text-xs">Matched Blocks</TableHead>
                    <TableHead className="text-xs">Match Ratio</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {results.map((r) => (
                    <TableRow key={r.instance_id} className="border-zinc-800/50">
                      <TableCell className="font-mono text-sm">{r.instance_id}</TableCell>
                      <TableCell className="font-mono text-sm">{r.matched_blocks.toLocaleString()}</TableCell>
                      <TableCell>
                        <div className="flex items-center gap-2">
                          <span className="font-mono text-sm w-16">{r.match_ratio.toFixed(1)}%</span>
                          <div className="h-2 flex-1 rounded-full bg-zinc-800 overflow-hidden max-w-[160px]">
                            <div
                              className="h-full rounded-full bg-green-500 transition-all duration-500"
                              style={{ width: `${Math.min(r.match_ratio, 100)}%` }}
                            />
                          </div>
                        </div>
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            )}
          </CardContent>
        </Card>
      )}
    </div>
  );
}
