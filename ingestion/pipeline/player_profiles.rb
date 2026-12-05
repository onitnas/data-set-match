require "json"

def register(params)
  @seasons = {}
  Dir.glob(File.join(params.fetch("directory"), "*.json")).each do |path|
    begin
      player = JSON.parse(File.read(path))
      next unless player.is_a?(Hash) && player["stats"].is_a?(Array)

      player["stats"].each do |stats|
        next unless stats.is_a?(Hash) && stats["type"] == "singles"
        season = stats["season"].to_s
        next unless season.match?(/\A\d{4}\z/)

        profile = { "season" => season }
        %w[rank matches_won matches_lost titles].each do |field|
          value = stats[field].to_s
          profile[field] = value.to_i if value.match?(/\A\d+\z/)
        end
        @seasons[[player["player_key"].to_s, season]] = profile
      end
    rescue JSON::ParserError, SystemCallError => e
      warn("Profilo giocatore illeggibile (#{path}): #{e.message}")
    end
  end
end

def filter(event)
  season = event.get("[snapshot][match][tournament_season]").to_s
  { "first" => "a", "second" => "b" }.each do |position, side|
    id = event.get("[snapshot][match][#{position}_player_key]").to_s
    profile = @seasons[[id, season]]
    event.set("player_#{side}_profile", profile) if profile
  end
  [event]
end
