package xyz.walk8243.cosm.ingestion.repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import xyz.walk8243.cosm.ingestion.domain.Space;

@Repository
public class SpaceRepository {

	private final JdbcClient jdbcClient;

	public SpaceRepository(JdbcClient jdbcClient) {
		this.jdbcClient = jdbcClient;
	}

	public List<Space> findAll() {
		return jdbcClient.sql("""
						SELECT id, slug, name, created_at, updated_at
						FROM spaces
						ORDER BY created_at ASC, slug ASC
						""")
				.query(this::mapSpace)
				.list();
	}

	public Optional<Space> findById(UUID id) {
		return jdbcClient.sql("""
						SELECT id, slug, name, created_at, updated_at
						FROM spaces
						WHERE id = :id
						""")
				.param("id", id)
				.query(this::mapSpace)
				.optional();
	}

	private Space mapSpace(ResultSet rs, int rowNum) throws SQLException {
		return new Space(
				rs.getObject("id", UUID.class),
				rs.getString("slug"),
				rs.getString("name"),
				rs.getObject("created_at", OffsetDateTime.class).toInstant(),
				rs.getObject("updated_at", OffsetDateTime.class).toInstant()
		);
	}

}
